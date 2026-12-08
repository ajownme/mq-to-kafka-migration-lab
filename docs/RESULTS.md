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
- **S04's 451,377 ms lock wait is real, and it is the batch job's (P4, resolved 2026-12-08).**
  The live lock-wait p95 peaked at 7.5 min at t=900 (1,349 s by t=1800), although the app's lock
  timeout is 5 s. The earlier guess (the monitor counting the injector's own session) was wrong.
  - **From the recording:** from t~452 s the signal grows by exactly 10 s every 10 s. That is one
    session waiting continuously. The rows are not consistent with many 5 s app timeouts.
  - **From the code:** every batch-job run starts its first 1,000-row chunk at id 1, and the stale
    lock holds ids 1-1,000. The batch job, unlike the app, sets no `lock_timeout`.
  - **Live check:** a 90 s stale lock plus a 1,000-row batch request. `pg_stat_activity` showed
    `legacy.batch_job` waiting on Lock for 16 -> 31 -> 47 -> 62 s, while `legacy.app` waits stayed
    at 2-3 s.
  - **Side effects:**
    1. The monitor reported the blocked batch job as `top_writer` from t=670, while it wrote
       nothing. `writers()` now ignores sessions waiting on a lock (test added). The recorded fact
       is kept as is; see DATA-CONTRACT known limits.
    2. **New:** legacy-sync (B3) also has no `lock_timeout`. In the live check it waited 18 -> 65 s
       on a locked row, and because the reverse lane is applied in order, every modern event
       queued behind it. A stale lock in legacy now stalls the whole modern -> legacy lane
       (backlog).
  The magnitude is therefore right, but it measures the batch job's stall, not the app's
  experience. The synthetic S04 (5,891 ms) models only the app.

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
python scripts/delivery_test.py                                     # kill bridge + consumer, 20x
python scripts/delivery_test.py --targets activemq,kafka --crashes 6 --backlog 8 [--persistent]
```

A test producer sends 200 events/s for 300 s to ActiveMQ, spread over 300 keys with a version
counter per key. It counts an event as sent only once the broker confirms it with a STOMP receipt.
If the broker goes away, it reconnects and resends every unconfirmed event under the same
`event_id`. While the load runs, the script kills services with `docker kill` (SIGKILL, no graceful
shutdown). It then waits for the modern DB to drain and reconciles every event across three places:
what the broker confirmed, what is in Kafka (scanned from offset 0), and the modern DB's final
`version` and `apply_count` per key ([delivery.py](../src/migration_lab/delivery.py)). The JSON for
each run is in [`evidence/delivery/`](../evidence/delivery/). One run per configuration.

### 6a. Killing the bridge and the consumer: nothing lost, nothing applied twice

20 kills, alternating between the bridge and the modern service every ~14 s, each down for 2-8 s.
All of them happened during the load. The same seed and crash schedule were used throughout.

| | Version guard (default) | Naive upsert | Version guard, after the P1b fixes |
|---|---|---|---|
| Events confirmed by the broker | 59,999 | 59,999 | 59,998 |
| Lost | **0** | 0 | **0** |
| Duplicate copies in Kafka | 6 | 3 | 1 |
| Arrived out of order per key | **0** | 0 | **0** |
| Keys with a wrong final version | **0** | 0 | **0** |
| Applies in the DB | **59,999 (one per event)** | 60,109 | **59,998** |
| Events applied twice | **0** | **110** | **0** |

- **The bridge is at-least-once, as designed.** It acks the ActiveMQ message only after Kafka
  confirms the write, so a kill loses nothing but resends whatever Kafka already had.
- **The consumer re-reads more than the bridge resends.** With auto-commit, everything since the
  last offset commit (up to 5 s) is read again after a restart. That is where 107 of the 110 double
  applies in the naive run came from; the other 3 were bridge duplicates.
- **The version guard turns at-least-once into effectively-once.** `WHERE records.version <
  EXCLUDED.version` drops every resent or re-read copy.

### 6b. Killing the brokers: non-persistent queues lost 47% of the events

6 kills, alternating between ActiveMQ and Kafka. Before each ActiveMQ kill the bridge is stopped for
8 s, so events are queued when the broker dies. After each kill the script waits until the broker
serves again before it continues.

| | Non-persistent sends (old default) | `persistent:true` + P1b fixes |
|---|---|---|
| Events confirmed by the broker | 52,778 | 52,029 |
| **Lost (confirmed, never reached Kafka)** | **24,831 (47%)** | **0** |
| Duplicate copies in Kafka | 0 | 174 |
| Stale copies (older than one already in Kafka) | 0 | 13 |
| Events applied twice / keys with a wrong final version | 0 / 0 | 0 / 0 |
| Kafka serving again after a kill | 47-49 s | 62-66 s |
| ActiveMQ serving again after a kill | 8-9 s | 9-11 s |
| Events the producer had to resend | 110 | 21,227 |

- **Where the loss comes from.** STOMP sends are non-persistent unless the sender asks otherwise, so
  ActiveMQ keeps them in memory. A direct check (`python scripts/mq_persistence_probe.py
  [--persistent]`) confirmed it: 1,001 queued non-persistent messages were gone after an ActiveMQ
  restart, and 1,001 persistent ones all survived.
- **Why the loss is so large.** It's an inference from the crash timeline, not separately measured:
  after a Kafka kill the bridge can't forward for the ~50 s Kafka needs to recover, so events pile up
  in ActiveMQ. The next ActiveMQ kill then wiped that whole backlog, not only the 8 s of staged
  queue.
- **Kafka recovery is slow on this disk.** After a SIGKILL, Kafka recovers 83 logs ("no clean
  shutdown file") before it accepts clients again: 47-66 s on this HDD, against 2-4 s of actual
  downtime.
- **Durability has a cost.** With persistent sends, broker receipts lag far behind on this disk,
  so each reconnect resent ~7,000 unconfirmed events (21,227 in total). They show up as Kafka
  duplicates and stale copies, and the version guard drops them.

**The fixes (P1b), all in the "after" runs:**
- The legacy app sends with `persistent:true`.
- The consumer stores an offset only after the DB write or the DLQ hand-off
  (`enable.auto.offset.store=false`), which closes the window where a crash could skip an event.
- The bridge's Kafka producer has `enable.idempotence=true`.

The before/after comparison mixes two changes, the persistence flag and these fixes. Persistence is
the one the loss mechanism points to.

### 6c. Killing the modern database: a stuck consumer, then a durability gap (2026-12-07)

`python scripts/delivery_test.py --targets modern-db --crashes 4 --persistent`: 4 kills of the
modern Postgres, one a minute, each down 2-6 s. Postgres served again 16-54 s after each start.

| | Before (dead-letter every error) | After (reconnect and retry) |
|---|---|---|
| Events confirmed by the broker | 59,999 | 59,999 |
| Dead-lettered | **48,149 (80%)** | **0** |
| Keys with a wrong final version | **300 of 300** | **0** |
| Applies missing | 48,149 | **157** |
| Events applied twice | 0 | 0 |

- **Before: one DB restart broke the consumer for good.** It opened its DB connection once and
  dead-lettered every failed event. After the first kill (at 60 s) the connection was dead, so
  every later event went to the dead-letter topic until the service was restarted by hand. Nothing
  was lost (the 48,149 missing applies are exactly the 48,149 dead letters), but the modern side
  stopped changing, and an alert would have read it as a downstream outage (S05).
- **The fix:** losing its *own* database is not the event's fault. The consumer now reconnects
  (waiting out "the database system is starting up") and retries the same event. Only errors on a
  healthy connection go to the dead-letter topic. The version guard makes a retry safe even if the
  lost attempt had committed. The injected S05 outage (`control.json` `fail`) still dead-letters as
  before, so the recorded scenarios are unchanged.
- **Still lost after the fix: 157 applies (0.26%).** The modern DB runs `synchronous_commit=off`
  (this disk took ~565 ms per fsync), so Postgres confirms a commit before it is on disk. The
  consumer then stores the Kafka offset. A kill wipes the last commits, and the consumer has already
  moved past them. Every key still ended on its correct final version, because a later version
  overwrote it. A kill right after a key's last update would leave that key stale.
  157 over 4 kills is ~39 per kill, about 0.2 s at 200 events/s. That matches Postgres's 200 ms WAL
  writer interval. This is an inference from the numbers; it was not traced commit by commit.
  The fix is a consumer redesign, P1d (next section).

### 6d. Durable apply: 0 missing (P1d, 2026-12-07)

The consumer now takes up to 500 events from Kafka at a time and applies them in **one
transaction with `synchronous_commit=on`** for its own session (the server default stays off). It
then flushes any dead letters to Kafka, and only then stores the offsets. That costs one fsync per
batch instead of one per event. On a lost connection it reconnects and retries the whole batch;
the version guard makes that safe. A statement error on a healthy connection rolls the batch back
and re-applies it event by event, so only the bad event is dead-lettered.

| Same tests, batch consumer | Modern DB, 4 kills | Bridge + consumer, 20 kills |
|---|---|---|
| Events confirmed by the broker | 59,998 | 59,998 |
| Lost / missing applies | **0 / 0** | **0 / 0** |
| Events applied twice / wrong final version | 0 / 0 | 0 / 0 |
| Dead-lettered | 0 | 0 |

Postgres took 18-77 s to serve again after each kill. Three of the four DB kills fell fully inside
the load; the fourth was still recovering when the load ended. The batch consumer drained at up to
**1,740 events/s** during catch-up (`consumer_throughput_per_s`, modern telemetry), so batching
made it faster as well as durable.

Live recordings in `data-v1` were made with the earlier one-event-at-a-time consumer.

**Still not tested:**
- **More than one partition.** Each topic has one partition, so per-key order follows from partition
  order. With more partitions it holds because the bridge keys by `entity_id`.
- **Spread.** One run per configuration.

### 6e. Spread: three runs per crash test (2026-12-07/08)

Same code, different seeds (`delivery_test.py --persistent --seed 11|12`, `reverse_crash_test.py --seed 11|12`;
evidence files `20261207T2236*`, `T2346*`, `T2357*` and `*-reverse-*`):

| | run 1 | run 2 | run 3 |
|---|---|---|---|
| forward lane, 20 kills: events / lost / missing applies / applied twice | 59,998 / 0 / 0 / 0 | 59,999 / 0 / 0 / 0 | 59,999 / 0 / 0 / 0 |
| forward lane: duplicate copies in Kafka (absorbed by the guard) | 26 | 35 | 13 |
| reverse lane, 15 kills: events / lost / outbox left | 5,246 / 0 / 0 | 5,104 / 0 / 0 | 5,171 / 0 / 0 |
| reverse lane: conflicts parked / reverse DLQ growth | 32 / 32 | 140 / 176 | 25 / 25 |

The guarantees held in every run. In run 2 the reverse DLQ grew by 36 more than the conflicts:
- **Possible causes:** duplicate dead letters from a kill between the send and the commit (the
  designed behaviour), or conflicts on events published just before the test window. Not
  attributed.
- **Why run 2 had so many conflicts:** it started right after a forward-lane crash test, so the
  forward lane was still catching up.
- Conflict counts depend on forward-lane lag, so they spread widely (25-140).

## 7. Two systems side by side: the reverse lane (B3, verified 2026-12-07)

The modern app writes 2 updates/s to the modern DB through a transactional outbox. The bridge carries
them to ActiveMQ, and legacy-sync applies them to the legacy DB. The read-only monitor reconciles
both DBs every 10 s (`records_diverged`, `conflicting_versions`; only records settled for 30 s).

**Normal operation.** On a fresh stack, after the 20,000-row CDC snapshot, 386 modern updates had
reached the legacy DB within a few minutes of startup. The outbox was empty, `reverse_throughput_eps` was ~2.0, and the
reconciliation reported **0 diverged records and 0 conflicts**. No service restarted.

**S07 and S09 live** (`python scripts/record_live.py S07 S09`; peaks via `scripts/compare_live.py`):

| At t=600 s (evaluation time) | S07: legacy rule rejects modern events | S09: both sides update the same 20 records |
|---|---|---|
| `reverse_error_rate_per_s` (rejections) | 0.5-1.1 | **0** |
| `version_conflict_rate_per_s` | **0** | 0.1-0.9 |
| `reverse_dlq_depth` | 283 | 186 |
| `reverse_dlq_error_class` | `business_rule` | `write_conflict` |
| `records_diverged` | 242 (395 at t=900) | 1, flat (lab artifact, below) |
| `conflicting_versions` | 18 (117 at t=900) | 0 |
| forward lane (`dlq_depth`, `consumer_error_rate_per_s`) | 0, 0 | 0, 0 |

- **Rejections cascade into conflicts.** In S07, a rejected record stays one version behind in
  legacy. When the legacy app later updates it, both DBs hold the same version from different
  writers, so the reconciliation counts a conflict (18 at t=600, 117 at t=900) even though nothing
  collided on the reverse lane. The synthetic S07 was calibrated to this, and `write_conflict` was
  added to S07's `must_rule_out`, before any agent was scored.
- **A conflict that heals is a lost update.** The first clean S09 run, before conflicts were
  parked, showed legacy-sync detecting 0.2-0.5 conflicts/s while the reconciliation stayed flat
  (`records_diverged` 1, `conflicting_versions` 0). On 20 busy records the next update re-aligned
  both DBs on version within seconds, and the losing modern change was simply gone. A comparison on
  version and last writer cannot see that. legacy-sync now parks every conflicting event in the
  reverse DLQ as `write_conflict`, so the losing change is kept for a person to resolve. That
  recording was replaced by the one above (numbers from its console output, file not kept).
- **Lab artifact in S09:** `records_diverged` reads 1 throughout. The lab reset re-synced the DBs
  while one modern update was still in flight. The reset now stops the modern app, waits for the
  lane to drain, and skips records with pending outbox events; afterwards the reconciliation read 0.

**Lag turns into write conflicts** (`python scripts/delivery_test.py --persistent` with the
reverse lane running, [evidence](../evidence/delivery/20261207T223633-idem-bridge+modern-service-20crash.json)).
The forward guarantees held: 59,998 events, 0 lost, 0 applied twice. But afterwards the
reconciliation showed **161 records diverged, all same-version conflicts**, and legacy-sync had
parked 175 events as `write_conflict` (0 in normal operation). From the telemetry timeline, an
inference that was not traced event by event:
- At t=176 s the scheduled batch job rewrote 5,000 legacy rows (`legacy_write_rate_per_s` 499).
- The modern consumer was ~46,700 events behind at t=302 (crash test load plus that batch), so the
  modern DB was stale on those rows for minutes.
- The modern app kept writing at 2/s, from those stale versions, so its writes reused version
  numbers the legacy side had already used. The conflicts surfaced when the reverse lane flushed
  (166 between t=302 and t=322).

The two DBs disagreed on 161 records. A forward-lane backlog is not only stale reads on the
modern side; with two writers it becomes conflicting writes.

**Correction (2026-12-07, B13).** This section first said "nothing was lost (every losing change is
parked)". That was not verified, and the code could not have verified it. The old guard parked a
modern write only when legacy had the *same* version. A write made on a copy two or more versions
stale arrived older than the legacy row, looked exactly like a redelivery, and was acknowledged and
dropped. How many of those happened in this run is unknown: they left no trace. Fixed below.

### 7a. Inbox and optimistic concurrency; crash test of the reverse lane (B13, verified 2026-12-07)

The fix:
- legacy-sync records every processed `event_id` in an inbox table, in the same transaction as
  its effect, so a redelivery is recognised as a duplicate by id, not by version.
- modern-app sends the `base_version` each write was made against, registered as
  `modern.record_updated` v2 ([EVENT-CONTRACT.md](EVENT-CONTRACT.md)). legacy-sync applies an
  event only if legacy is still at that version; anything else is parked as `write_conflict`.
- The dead letter is sent before the transaction commits, so a crash in between duplicates it
  instead of losing it (`tests/test_reverse_lane.py` simulates exactly that).

Crash test (`python scripts/reverse_crash_test.py`, [evidence](../evidence/delivery/20261207T232159-reverse-modern-app+bridge+legacy-sync-15crash.json)):
- **Setup:** 300 s of modern writes at 20/s, with 15 SIGKILLs in rotation on modern-app, the
  bridge (both lanes) and legacy-sync, each down 2-7 s.
- **Check:** every modern event in Kafka is looked up in the inbox.

| | |
|---|---|
| modern events in Kafka | 5,246 (0 duplicate copies) |
| processed by legacy-sync | **5,246, 0 lost** |
| applied / parked as `write_conflict` | 5,214 / 32 |
| reverse DLQ growth | 32 (every conflict parked, none duplicated in this run) |
| outbox rows left unpublished | 0 |
| drain after the load | 10.6 s |

The 32 conflicts are concurrent writes made visible: legacy-app kept updating random records while
bridge kills delayed the forward lane. The monitor's reconciliation then showed 20 records diverged
(`conflicting_versions` 20), the records behind those parked events, waiting for a person.

Not measured:
- How many of the 32 would the old code have dropped silently? The two versions were not run on
  the same schedule.
- Kills of ActiveMQ and Kafka during reverse traffic.
- A single run, so no spread.

Note: `data-v1.1` was recorded before this change. With base-version checks, a re-recorded S09
would park stale-base writes as well, so its conflict rates would be higher.

| Synthetic vs live (peak up to t=600) | synthetic | live |
|---|---|---|
| S07 `reverse_dlq_depth` | 308 | 283 |
| S07 `reverse_error_rate_per_s` | 0.91 | 1.10 |
| S09 `reverse_dlq_depth` | 149 | 186 |
| S09 `version_conflict_rate_per_s` | 0.55 | 0.90 |

### 7b. A stale lock on the reverse lane: park, move on, replay (P5, verified 2026-12-09)

Before P5, legacy-sync waited on a locked legacy row forever, so one idle session holding locks
stopped every modern -> legacy event (found in P4). Now each transaction has a 200 ms
`lock_timeout`; after one retry the event is parked as `lock_timeout` and the lane moves on. An
operator sends parked events back in order with `migration-lab replay-reverse-dlq` (DECISIONS 17).

Test: `python scripts/reverse_crash_test.py --crashes 0 --duration 240 --hold-lock 90 --replay`,
the reverse-lane test from 7a without kills: 240 s of modern writes at 20/s, and from t=60 s a
session holds `FOR UPDATE` locks on legacy rows 1..1000 (5% of the 20,000 records) for 90 s.
"Before" is the same image with `LEGACY_SYNC_LOCK_TIMEOUT_MS=0` (wait forever). Fresh stack
(`down -v`), A and B alternated:

| | A, before | B, P5 | A2, before | B2, P5 |
|---|---|---|---|---|
| reverse events processed while the lock was held | 8 (0.09/s) | **1,795 (19.9/s)** | 16 (0.18/s) | **1,807 (20.1/s)** |
| modern events in Kafka / lost | 4,817 / 0 | 4,817 / 0 | 4,778 / 0 | 4,841 / 0 |
| parked as `lock_timeout` / `write_conflict` | 0 / 475 | 90 / 13 | 0 / 15 | 84 / 21 |
| replay: moved / applied | 475 / 0 | 0 (see below) | 15 / 0 | 105 / 2 |
| evidence | [A](../evidence/delivery/20261209T000228-reverse-modern-app+bridge+legacy-sync-0crash-lock90s.json) | [B](../evidence/delivery/20261209T000850-reverse-modern-app+bridge+legacy-sync-0crash-lock90s.json) | [A2](../evidence/delivery/20261209T001745-reverse-modern-app+bridge+legacy-sync-0crash-lock90s.json) | [B2](../evidence/delivery/20261209T002339-reverse-modern-app+bridge+legacy-sync-0crash-lock90s.json) |

What this shows:
- **The lane no longer stalls.** Before, it processed 0.1-0.2 events/s while the lock was held
  (only events not queued behind a locked row); with P5, 20/s, the full load rate.
- **Nothing is lost either way.** Every modern event in Kafka has an inbox outcome; every parked
  event is in the reverse DLQ.
- **The replay recovered almost nothing, and that is correct here.** In B2, 103 of the 105
  replayed events failed their `base_version` check again. The legacy table says why: 850 of
  rows 1..1000 carry a legacy write stamped 16:25 UTC, inside the hold (16:24:39-16:26:09).
  `updated_at` is the transaction's start: a batch-job chunk on the low ids started during the
  hold, waited on the same lock (the batch job has no lock timeout; P4) and committed when it was
  released. The parked modern writes were made on
  versions legacy then changed, so they are real conflicts, and the replay parked them again
  instead of overwriting the batch job's changes. A lock with no competing legacy writer behind it
  would replay cleanly (`tests/test_reverse_lane.py` covers both paths); that case was not run live.
- **A stall makes conflicts.** A parked 475 conflicts, A2 only 15: when the batch job ran relative
  to the stall differs between runs, and a stalled lane holds modern writes back while legacy
  moves on.

Two problems the first runs found, both fixed before the table above:
1. **An unbounded replay.** The first version replayed every parked `write_conflict` in the DLQ:
   90,557 messages from days of earlier tests
   ([evidence](../evidence/delivery/20261208T221843-reverse-modern-app+bridge+legacy-sync-0crash-lock90s.json)).
   A real conflict is parked again by its replay, so the replayer could also pick it up again.
   The replay is now bounded to messages parked before it started, and `--since` limits it to an
   incident. After that run the monitor counted 4,735 diverged records and conflicts kept arriving
   with no test load (a later run in that state:
   [1,100 conflicts](../evidence/delivery/20261208T234312-reverse-modern-app+bridge+legacy-sync-0crash-lock90s.json));
   the stack was wiped and the runs above were made on a fresh one. Why that replay diverged the
   records is not isolated (BACKLOG).
2. **A selector does not see a deep queue.** In B the replay moved 0: ActiveMQ Classic matches a
   selector only against the messages a queue has paged in (200 by default), and A's 475
   re-parked conflicts were at the head. A probe (500 non-matching messages, then 5 matching) got
   0 of 5 with the default and 5 of 5 after the DLQs were given `maxPageSize` 100,000
   (`infra/activemq/activemq.xml`). B2, with A2's re-parked messages ahead, moved all 105.

Not measured: a stale lock with no legacy writer queued behind it, live; lock timeouts other than
200 ms; the lane under kills and a stale lock at once. Before the reset, an A run on the older
state: 0.21 events/s while held, 33 conflicts
([evidence](../evidence/delivery/20261208T221355-reverse-modern-app+bridge+legacy-sync-0crash-lock90s.json)).

## 9. Observability: end-to-end lag next to CDC lag (P3, verified 2026-12-07)

`docker compose --profile apps --profile observability up -d`, then the S01 injector with a smaller
batch, `python -m migration_lab.injector burst --n 150000`. Values queried from Prometheus over the
7 minutes after the injection (30 s steps):

| signal | before | max | 7 min later |
|---|---|---|---|
| `legacy_write_rate_per_s` | 6.9 | 602 | 7.1 |
| `cdc_source_lag_s` | 0.24 | **1.27** | 0.33 |
| `consumer_group_lag` | 3 | **1,556** | 14 |
| `e2e_lag_s_p95` (new) | 2.43 | **4.79** | 2.99 |

The CDC lag panel says the burst barely happened; the end-to-end lag doubled, and the consumer
backlog shows where the events waited. This is one small burst that drained within a minute. It
shows the signal moves where CDC lag does not, not how far it moves in a real incident (the full
S01 is 500k rows).

Notes:
- `e2e_lag_s_p95` is measured in the modern consumer after each durable batch: now minus
  Debezium's commit timestamp for CDC rows, or the legacy app's send time for bridge events. All
  containers share the Docker VM's clock.
- The baseline of about 2.4 s includes the bridge (0.15 CPU) and the consumer's 1 s fetch window.
- The signal is new in the taxonomy, so recordings before 2026-12-07 (`data-v1.1`) do not have it.

## 8. Not measured yet

- **Repeat runs** of every crash test, for spread (section 6).
- **Repeat live runs.** One recording per scenario, so there is no spread.
- **Crash tests of the reverse lane itself** (outbox relay, legacy-sync) with per-event reconciliation.
