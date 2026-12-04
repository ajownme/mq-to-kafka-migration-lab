# Results

Every number on this page comes from a command in this repo, shown with its table. Live numbers come
from one machine (see [SETUP.md](SETUP.md)) and carry the date they were recorded. Agent scores on
these incidents live in the companion repo
[ai-incident-triage-agents](https://github.com/ajownme/ai-incident-triage-agents) (section 5).

## 1. What each fault did to the live pipeline (verified, 2026-12-03)

```
python scripts/record_live.py            # 10 scenarios, ~3.5 h, writes snapshots-live/
migration-lab gen-snapshots              # synthetic snapshots for comparison
python scripts/compare_live.py           # this table
```

Peak of each evidence signal up to the evaluation time. Synthetic data was written first, from how
these incidents usually look. Live is what the Docker stack actually did when the fault was injected.

| scenario | signal | synthetic peak | live peak |
|---|---|---|---|
| S01 write burst | `cdc_source_lag_s` | 93.67 | **18.55** |
|  | `consumer_group_lag` | 43.20 | **121,926** |
|  | `legacy_write_rate_per_s` | 1,820 | 1,802 |
| S02 slow consumer | `cdc_source_lag_s` | 2.51 | 1.40 |
|  | `consumer_group_lag` | 2,314 | 8,758 |
|  | `consumer_process_ms_p95` | 900 | 805 |
|  | `legacy_write_rate_per_s` | 7.34 | 504 |
| S03 bridge saturation | `bridge_cpu_throttle_ratio` | 1.06 | 1.00 |
|  | `bridge_send_latency_ms_p95` | 559 | 1,512 |
|  | `legacy_write_rate_per_s` | 406 | 1,168 |
|  | `queue_depth` | 19,495 | 37,958 |
| S04 stale lock | `db_blocking_session_age_s` | 900 | 875 |
|  | `db_blocking_session_idle_s` | 895 | 875 |
|  | `db_lock_wait_ms_p95` | 5,891 | **451,377** |
| S05-A outage, idempotent consumer | `consumer_error_rate_per_s` | 10.32 | 502 |
|  | `dlq_depth` | 480 | **7,401** |
| S05-B outage, non-idempotent | `consumer_error_rate_per_s` | 10.32 | 14.08 |
|  | `dlq_depth` | 480 | 2,410 |
| S06-A schema drift | `consumer_error_rate_per_s` | 2.25 | 3.25 |
|  | `dlq_depth` | 746 | 709 |
| S08 stalled consumer | `consumer_error_rate_per_s` | 0.13 | 0.00 |
|  | `consumer_group_lag` | 3,623 | 3,682 |
|  | `consumer_throughput_per_s` | 12.21 | 501 |
| S10-A planned batch (benign) | `cdc_source_lag_s` | 52.18 | 11.46 |
|  | `legacy_write_rate_per_s` | 1,464 | 1,103 |
| S10-B busy plateau (benign) | `bridge_cpu_throttle_ratio` | 1.05 | 1.00 |
|  | `queue_depth` | 30.13 | 215 |

What stands out:

- **S01: the backlog moved one hop downstream.** Debezium mostly kept up (CDC lag peaked at 18.6 s,
  briefly), while the Kafka consumer fell 121,926 events behind. The synthetic model put the lag in
  CDC. A dashboard alerting on CDC lag would have stayed green.
- **S05: dead-letter volume depends on what is in flight when the outage hits.** In S05-A about
  5,000 events were dead-lettered within ~10 s of the outage starting (error rate peaked at 502/s).
  The consumer was draining a backlog, and every in-flight event failed at once. After that it
  added ~10/s. S05-B started with no backlog and grew steadily at ~10/s to 2,410. Idempotency
  does not change the count; it changes whether replay is safe. One run each.
- **S10-B: a pinned throttle with a near-empty queue.** CPU throttle 1.00 while the bridge kept up
  (queue peak 215, then 3 at steady state). The S03 calibration below explains why.
- **S02 and S06-A match the synthetic shape closely.** S08 (stall) matches on lag.
- **Open question, S04:** live lock-wait p95 peaked at 451,377 ms (7.5 min), although the app's
  lock timeout is 5 s. The likely cause is the monitor counting sessions other than the app's
  (for example the injector's own lock holder) in `pg_stat_activity` wait times. This is not
  verified yet; until it is, read S04's live lock-wait magnitude as unreliable. The blocker
  age/idle signals agree with synthetic.

## 2. S03 calibration: making a bridge saturate realistically (verified, 2026-11-18)

At the original 1.0 CPU limit the bridge **never saturated**: ramping to 1,442 events/s, CPU
throttle peaked at 0.05 and the modern consumer gave out first. The fix was to calibrate rather
than assume:

| bridge CPU | ramp | result |
|---|---|---|
| 1.0 | 50 -> 1,442 eps | no saturation; throttle 0.05; consumer lag 84,443 (wrong component failed) |
| **0.15** | 50 -> 900 eps over 1,080 s | throttle 0.61 by t=300 s, pinned at 1.0 from 540 s, queue backs up from ~960 s, matching the spec's onset |

Step tests at 0.15 CPU: fully throttled from ~480 events/s, but backing up only near ~770
events/s, because under pressure the bridge batches more (STOMP prefetch, Kafka producer
batching). Its CPU cost per event falls from ~0.85 ms to ~0.4 ms. **Throttle ratio is a leading
signal, not a saturation signal.** Details: [ARCHITECTURE.md](ARCHITECTURE.md) (known gaps),
[LESSONS.md](LESSONS.md) section 2.

## 3. Fault smoke test (verified, 2026-10-30)

`make fault-smoke` runs every fault once on the live stack (~45 min) and reports per phase. Every
fault moved the signals its scenario names as evidence. The per-scenario numbers are in
[ARCHITECTURE.md](ARCHITECTURE.md) (known gaps). Short phases, so this is a check that each fault
works, not a recording.

## 4. The incident dataset (verified)

```
python scripts/package_data.py 1         # -> dist/incident-dataset-v1.zip + MANIFEST.json
```

Release [`data-v1`](https://github.com/ajownme/mq-to-kafka-migration-lab/releases/tag/data-v1): 11
synthetic + 10 live snapshots, scenarios and ground truth, with SHA-256 per file
([DATA-CONTRACT.md](DATA-CONTRACT.md)). The synthetic snapshots are deterministic: rebuilding from
this repo reproduces all 23 files of `data-v1` byte for byte (checked 2026-12-04 by comparing
manifests).

**Ground-truth changes after the live run** (2026-12-04, included in `data-v1`):
- S01's evidence accepts either CDC lag or consumer lag (section 1).
- S03 needs rising load or queue growth besides CPU throttle (section 2).

The reasons and the agent scores from before are logged in the
[AI repo's change log](https://github.com/ajownme/ai-incident-triage-agents/blob/main/docs/RESULTS.md#6-answer-key-change-log).

## 5. How agents did on these incidents (summary)

Scored in [ai-incident-triage-agents](https://github.com/ajownme/ai-incident-triage-agents), where
the full tables and commands are. In one line: a rules agent written from the synthetic data scored
**0.815** on the live versions of its own scenarios. It missed the live S01 entirely and raised false
alarms on both benign controls. A version rewritten from the live findings scored **0.995** on the
same scenarios but still raised false alarms on both controls. These incidents are hard to triage
because live behaviour differs from the textbook shape.

## 6. Delivery guarantees under crashes (verified, 2026-12-04)

```
python scripts/delivery_test.py         # live stack up; ~7 min; JSON -> evidence/delivery/
```

A test producer sent 200 events/s for 300 s to ActiveMQ, spread over 300 keys with a version
counter per key. Meanwhile the bridge and the modern service were each killed 10 times
(`docker kill`, SIGKILL, no graceful shutdown), alternating every ~14 s and down 2-8 s each. All 20
crashes fell inside the load. The script then waits for the modern DB to drain and reconciles
every event across three places: what was sent, what is in Kafka (scanned from offset 0), and the
modern DB's final `version` and `apply_count` per key ([delivery.py](../src/migration_lab/delivery.py)).
Same seed and crash schedule in both runs; only the consumer's upsert differs.

| | Version-guarded upsert (default) | Naive upsert (`MODERN_IDEMPOTENT=false`) |
|---|---|---|
| Events sent | 59,999 | 59,999 |
| Lost (never reached Kafka) | **0** | 0 |
| Duplicate copies in Kafka (bridge redelivery) | 6 | 3 |
| Arrived out of order per key | **0** | 0 |
| Keys with a wrong final version | **0** | 0 |
| Applies in the DB | **59,999 (one per event)** | 60,109 |
| Events applied twice | **0** | **110** (3 from bridge duplicates, 107 from the consumer re-reading after a crash) |
| Dead-lettered | 0 | 0 |
| Drain time after load | 81 s | 50 s |

Evidence: [`evidence/delivery/`](../evidence/delivery/).

What it shows:
- **The bridge is at-least-once, as designed.** It acks the ActiveMQ message only after Kafka
  confirms the write, so a kill loses nothing but resends whatever Kafka had already taken (3-6
  copies per 10 kills).
- **The modern service also re-reads after a crash**, and more than the bridge resends: with
  auto-commit, everything since the last offset commit (up to 5 s) is read again. That is where
  107 of the 110 double applies came from.
- **The version guard turns at-least-once into effectively-once.** `WHERE records.version <
  EXCLUDED.version` drops every resent or re-read copy. With it, 59,999 events became exactly
  59,999 applies.

What this does **not** prove (not tested):
- **Broker crashes.** Only the bridge and the consumer were killed, not ActiveMQ, Kafka or Postgres.
  The legacy app and the test producer send STOMP messages without `persistent:true`, so ActiveMQ
  holds them in memory. By that reading of the code, an ActiveMQ restart would lose queued events.
  Not run.
- **The consumer's commit window.** Auto-commit stores an offset when `poll()` returns the message,
  before the DB write. A kill that lands after a background commit but before the write would lose
  that event. That window is milliseconds wide, and no loss was seen in 20 kills, but it exists. The
  fix is to store the offset after processing (`enable.auto.offset.store=false` + `store_offsets`).
  Backlog.
- **Ordering beyond one partition.** Each topic has one partition, so per-key order follows from
  partition order. With more partitions it holds only because the bridge keys by `entity_id`.
- **The producer's own retries.** The bridge's Kafka producer does not set `enable.idempotence`, so a
  Kafka broker error could make it retry and duplicate or reorder. Kafka never failed in this test.
- **Spread.** One run per mode.

## 7. Not measured yet

- **Broker crashes** (ActiveMQ, Kafka, Postgres) during the delivery test (section 6).
- **Repeat live runs.** One recording per scenario, so there is no spread.
- **The reverse lane** (modern -> legacy) and its scenarios S07/S09.
