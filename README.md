# mq-to-kafka-migration-lab

**A legacy message-queue system being migrated to Kafka, built for real, broken on purpose, and
measured.**

When a legacy system is replaced piece by piece (the *strangler fig* pattern), old and new run side
by side. Events cross from a message queue to Kafka through a bridge, database changes stream
across through change-data-capture, and the modern side's own writes flow back to legacy. The hardest incidents happen at those joints. This lab runs that
setup in Docker, injects the faults such systems really have, and records what the pipeline does.

```mermaid
flowchart LR
  subgraph Legacy
    APP[Legacy app] --> MQ[(ActiveMQ)]
    APP --> LDB[(Legacy Postgres)]
    BATCH[Batch job] --> LDB
    SYNC[Legacy sync] --> LDB
  end
  subgraph Bridge
    BR[mq-kafka-bridge]
    CDC[Debezium CDC]
  end
  subgraph Modern
    K[(Kafka)]
    MS[Modern service]
    MDB[(Modern Postgres + outbox)]
    MAPP[Modern app] --> MDB
    DLQ[(Dead-letter topic)]
  end
  MQ --> BR --> K
  LDB --> CDC --> K
  K --> MS --> MDB
  MDB -->|outbox| K -->|reverse lane| BR -->|reverse lane| SYNC
  MS -->|failures| DLQ
  FI{{Fault injector}} -.-> BATCH & BR & MS & LDB
  MON[[Read-only monitor + reconciliation]] -.-> LDB & MDB & CDC
```

## What this demonstrates

| Area | In this repo |
|---|---|
| MQ <-> Kafka bridging | both directions: STOMP -> Kafka with the MQ ack after Kafka confirms, and Kafka -> STOMP with the offset commit after the broker's receipt; echo guards on `origin`; fail-fast exit instead of a silent zombie ([bridge.py](src/migration_lab/services/bridge.py)) |
| Two systems side by side | modern writes flow back to legacy through a **transactional outbox** ([modern_app.py](src/migration_lab/services/modern_app.py)); a reverse-lane sink with a version guard, write-conflict detection and a dead-letter queue for business-rule rejections ([legacy_sync.py](src/migration_lab/services/legacy_sync.py)); a read-only reconciliation of both databases |
| Change-data-capture | Debezium 2.7 on Postgres logical replication into Kafka; lag via JMX/Jolokia |
| Consumer design | batched, durable (one synchronous commit per batch, offsets after it), version-guarded upserts that absorb redelivered and re-read events, a dead-letter topic with failure class and event age, validation against a registered reader schema |
| Capacity and backpressure | a CPU-capped bridge calibrated until it saturates realistically ([RESULTS.md](docs/RESULTS.md#2-s03-calibration-making-a-bridge-saturate-realistically-verified-2026-11-18)) |
| Fault injection | write bursts, slow and stalled consumers, load ramps, stale DB locks, downstream outages, schema drift, reverse-lane rejections, write conflicts, all switched at runtime; SIGKILL crash tests of every component |
| Observability | read-only collection from `pg_stat_activity`, `pg_stat_user_tables`, JMX, and service telemetry; end-to-end lag (source commit to consumer apply); Prometheus + a provisioned Grafana dashboard, generated from code, one row per on-call question ([SETUP.md](docs/SETUP.md#dashboards-optional-p3)) |
| Operations | pinned images, health checks, restart policies, a fault smoke test, CI |
| Event contracts | a file-based schema registry: immutable versions, FULL_TRANSITIVE compatibility and consumer-driven reader schemas checked in CI. It flags S06's drift before deploy, and S07's root cause without running anything ([EVENT-CONTRACT.md](docs/EVENT-CONTRACT.md)) |
| Data engineering | live incidents recorded into a versioned, checksummed dataset with a written contract ([DATA-CONTRACT.md](docs/DATA-CONTRACT.md)) |

## Five things the live pipeline showed

From 12 incidents recorded on the running stack and crash tests (all numbers in [RESULTS.md](docs/RESULTS.md)):

1. **The CDC lag dashboard would have stayed green during a real backlog.** In a batch write burst,
   Debezium's own lag peaked at 18.6 s, but the Kafka consumer fell **121,926 events** behind. The
   lag moved one hop downstream. Watch end-to-end lag, not only the connector's metric.
2. **A bridge pinned at 99% CPU throttle was healthy.** Under load it batches harder, so it stays fully
   throttled long before it actually falls behind. It saturated only at about 770 events/s against
   about 480 for full throttle. Alerting on throttle alone pages people for a busy, healthy bridge.
3. **Dead-letter volume depends on what is in flight.** A 240 s outage that hit while a backlog was
   draining dead-lettered about 5,000 events in 10 seconds (7,401 total). The same outage without a
   backlog: 2,410. Replay limits designed for the quiet case would have blocked the real one.
4. **Crashes duplicate events, and a broker crash can silently drop them.** Across 20 kills of
   the bridge and the consumer under load, nothing was lost and nothing was applied twice. With the
   upsert's version guard switched off, the same crashes applied 110 events twice. Killing the
   brokers instead lost **47%** of the events the broker had confirmed: STOMP sends are
   non-persistent by default, and Kafka needed ~50 s to recover, so a backlog built up in memory.
   With persistent sends: 0 lost.
5. **With two writers, lag becomes lost updates.** When both systems update the same record from
   the same version, every version guard drops the other side's change and nothing errors. On
   busy records the next write even re-aligned both databases, so reconciliation saw nothing while
   changes were lost. And a forward-lane backlog let the modern side write on stale data: 161
   conflicts after one crash test. Conflicting events are now parked, never dropped.

Also found and fixed while building it: a config file read on every message that capped
throughput at 330 msg/s, a bridge that showed "Up" while forwarding nothing, a latency metric that
measured the gap between messages, and a lag metric that froze when the consumer paused
([LESSONS.md](docs/LESSONS.md)).

## Start here

| If you want to... | Read |
|---|---|
| see what was learned | [docs/LESSONS.md](docs/LESSONS.md) |
| see the measurements and the commands behind them | [docs/RESULTS.md](docs/RESULTS.md) |
| see the components and design choices | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/DECISIONS.md](docs/DECISIONS.md) |
| see the incidents, with their correct and unsafe responses | [docs/SCENARIOS.md](docs/SCENARIOS.md) |
| run it | [docs/SETUP.md](docs/SETUP.md) |
| use the incident dataset | [docs/DATA-CONTRACT.md](docs/DATA-CONTRACT.md), release [`data-v1.1`](https://github.com/ajownme/mq-to-kafka-migration-lab/releases/tag/data-v1.1) |
| see the event schemas and what CI checks | [docs/EVENT-CONTRACT.md](docs/EVENT-CONTRACT.md) |
| see what's next | [docs/BACKLOG.md](docs/BACKLOG.md) |

## Quickstart

Replay mode, no Docker:
```bash
python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
pip install -e ".[dev,services]"
pytest -q
migration-lab gen-snapshots            # synthetic incidents
python scripts/compare_live.py         # what each fault did live vs synthetic
```

Live mode (Docker, ~3 GB RAM): `make apps-up`, `make register-cdc`, then
`python -m migration_lab.injector burst` (or `ramp`, `outage`, `stale-lock`, ...). Full steps,
Windows notes and troubleshooting are in [docs/SETUP.md](docs/SETUP.md).

## Status

| Part | State |
|---|---|
| Live stack, monitor, fault injector | **Runs** on Docker Desktop / WSL 2; every fault exercised |
| Live recordings | **12 scenarios** recorded (10 on 2026-12-03, S07/S09 on 2026-12-07), one run each; released as `data-v1.1` |
| Delivery guarantees | **Tested** with SIGKILLs under load ([RESULTS.md](docs/RESULTS.md#6-delivery-guarantees-under-crashes-verified-2026-12-04)): bridge and consumer (20 kills, 3 runs), ActiveMQ and Kafka (6), modern DB (4), the reverse lane (15 kills, 3 runs). After the fixes: **0 lost, 0 applied twice, order kept per key** for every component, in every run |
| Modern -> legacy lane, reconciliation, S07/S09 | **Runs** (2026-12-07); S07/S09 recorded live in `data-v1.1`. Inbox and optimistic concurrency (B13); reverse-lane crash test with 15 kills: **0 lost**, every conflict parked ([RESULTS.md](docs/RESULTS.md#7a-inbox-and-optimistic-concurrency-crash-test-of-the-reverse-lane-b13-verified-2026-12-07)) |
| Schema registry / contract checks | **Runs** (2026-12-07): `migration-lab contract-check` in CI; modern-service validates against its reader schema ([EVENT-CONTRACT.md](docs/EVENT-CONTRACT.md)) |

## Companion repo

[ai-incident-triage-agents](https://github.com/ajownme/ai-incident-triage-agents) uses these
incidents to build and evaluate AI triage agents. One result from there: a rules agent written from
the synthetic data diagnosed the live write burst as "benign".

Everything here is synthetic: no real company code, data or architecture. MIT license.
