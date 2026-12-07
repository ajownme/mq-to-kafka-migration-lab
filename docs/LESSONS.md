# Lessons

What building and breaking this pipeline taught. Every number comes from a command in this repo,
run on one dev laptop (Docker Desktop on WSL 2, 8 CPUs, 8 GB RAM, 5400 rpm HDD). Single runs unless
stated, so read them as orders of magnitude, not benchmarks.

Lessons about evaluating AI triage agents on these incidents (self-flattering evals, a gameable
scorer, rules that break on live data) are in [ai-incident-triage-agents](https://github.com/ajownme/ai-incident-triage-agents/blob/main/docs/LESSONS.md).

## 1. Synthetic and live disagree in ways that change the right diagnosis

| Scenario | Synthetic | Live (`make fault-smoke`, 2026-10-30) |
|---|---|---|
| S01 batch burst | CDC lag climbs to ~120 s | CDC lag peaks at ~2.7 s: Debezium keeps up; the burst shows as write rate, `top_writer` and consumer lag |
| S01 side effect | none | bridge send latency spikes to 3.5 s while Kafka absorbs the burst: an S03-like signal inside S01 |
| S04 stale lock | lock waits constant | with 50 locked rows the app hit one every ~80 s, so the signal blinked; the injector now locks 1,000 |
| S03 ramp | saturation at 360 eps on a 1.0 CPU bridge | no saturation at 1.0 CPU; recalibrated to 0.15 CPU (see section 2) |

**Monitoring blind spot.** In the scored live run (2026-12-03), the S01 burst pushed consumer lag
to **121,926 events**, while CDC lag peaked at only **18.6 s**, briefly, at t=160-230 s. An alert on
CDC lag at a 30 s threshold would have shown a healthy pipeline in the middle of the incident. The
lag simply moved one hop downstream. Watch end-to-end lag (source commit to consumer apply), not
only the CDC connector's own metric.

**Pinned throttle is not saturation.** On the benign S10-B, the bridge held CPU throttle at 0.99
while forwarding 540 events/s with 3 events queued (section 2). Alerting on throttle alone pages
people for a healthy, busy bridge.

**Real volumes break limits written against synthetic ones.** The synthetic S05-A dead-letter queue
held 480 events; live it held **7,401** after a 240 s outage: about 5,000 of them in the first ~10 s, because the outage hit while the consumer was draining a backlog, and every in-flight event failed at once. Without a backlog
(S05-B) it reached 2,410 at a steady ~10/s. The dead-letter count depends on what is in flight
when a dependency fails, not only on the outage length. A replay safety cap of 5,000 events per
batch would have blocked a correct replay. Derive limits from measured worst cases, and replay
in chunks rather than raising the cap.

What these did to triage agents (a rules agent written from the synthetic data scored 0.19 on live
S01 and raised false alarms on both benign controls) is in the companion
[ai-incident-triage-agents](https://github.com/ajownme/ai-incident-triage-agents) repo.

## 2. A saturating container is throttled long before it backs up

Synthetic S03 assumed the bridge's CPU-throttle ratio tracks saturation. Live, it does not. At a
0.15 CPU quota the bridge was throttled in ~100% of scheduler periods from ~480 events/s, yet kept
up until ~770 events/s, because under pressure it batches more (STOMP prefetch, Kafka producer
batching) and its CPU cost per event fell from ~0.85 ms to ~0.4 ms. At the original 1.0 CPU it
never saturated at all (throttle peaked at 0.05 at ~1,440 events/s).

So throttle ratio is a **leading** signal, and a pinned throttle is not an incident. That is why live
S10-B (load held at ~70% of measured capacity) is a genuinely hard negative control: throttle sits
at or near 1.0 while nothing is wrong.

## 3. The lab's own plumbing produced fake incidents before it produced real ones

Bugs that distorted telemetry before any fault was injected:

- **A config read per message.** Each service re-read the fault-switch file for every message; on
  a Docker Desktop bind mount that cost ~2.5 ms, capping the consumer near 330 msg/s. The S01 burst
  then looked like a 430,000-message backlog. Cached for 1 s, the backlog peaked at 8,660.
- **Pacing that ignored work time.** `sleep(1/rate)` after each event capped the load generator
  near 165 events/s, so the S03 ramp never ramped.
- **A zombie bridge.** One failed Kafka produce raised inside the STOMP listener thread and killed it
  silently: the container stayed "Up" and forwarded nothing. It now exits and is restarted, and
  ActiveMQ redelivers the unacked messages.
- **A latency metric that measured the wrong thing.** Delivery callbacks were only served when the
  next message arrived, so "send latency" was really the gap between messages (p95 ~700 ms -> ~10 ms).
- **A lag metric that froze.** Cached Kafka watermarks only move while the consumer fetches, so a
  paused consumer (S08) would have reported flat lag while the topic grew.

Lesson: validate the telemetry pipeline with no faults first, then one fault at a time.

## 4. Environment effects are first-class failure modes

- **fsync on Docker Desktop:** each Postgres commit took ~565 ms on this disk, which capped the
  legacy app far below its target rate. Both lab databases run `synchronous_commit=off`; DB timings
  are therefore not production-like.
- **Startup races:** without health checks, services started minutes before Postgres finished its
  first-time init (~3 min on this disk) and crashed. `depends_on` + health checks + restart policies.
- **Missing topics:** the modern service crashed on every fresh stack by reading the dead-letter
  topic's offsets before the first failure had created it.


## 5. Crash tests: duplicates came from the consumer, loss came from the broker

Detail: [RESULTS.md section 6](RESULTS.md#6-delivery-guarantees-under-crashes-verified-2026-12-04).

- **The expected culprit was the bridge.** It is the piece with an explicit ack, and a kill between
  the Kafka write and the ActiveMQ ack must resend. It did, but only 3-6 events across 10 kills.
- **The consumer re-read far more.** Auto-commit only commits every 5 s, so each kill replayed what
  had been processed since the last commit: 107 of the 110 double applies with the guard off.
- **So the defence belongs at the sink.** Tuning the bridge would not have fixed most of the
  duplicates. A version check in the upsert absorbs both sources, and the test proves it end to end
  instead of assuming it.
- **A clean result was hiding the bigger risk.** Killing only the processes in between, nothing
  was lost. Killing the brokers lost 47% of the events ActiveMQ had confirmed. The bridge did
  nothing wrong: STOMP sends are non-persistent by default, so the queue lived in memory, and a
  Kafka outage had just filled it. One header (`persistent:true`) took the loss to 0.
- **A 3-second kill is a 50-second outage.** After SIGKILL, Kafka replays its logs ("no clean
  shutdown file") before serving clients: 47-66 s on this disk. Outage budgets should use recovery
  time, not downtime.
- **A dependency outage must not be the event's fault.** The consumer sent every failed event to the
  dead-letter topic, including the failures caused by its own database being down. It also never
  reconnected, so a single 4 s Postgres restart dead-lettered 80% of the test load. Retry what is
  ours to fix (our connection); dead-letter only what is wrong with the event.
- **"Committed" depends on a setting.** With `synchronous_commit=off`, a commit Postgres has
  confirmed can still vanish in a crash. A DB kill lost 157 applies the consumer had already
  committed its offsets past. A speed setting chosen early for a slow disk turned out to be a
  delivery guarantee. Turning it back on per event would cost one fsync each (~565 ms here);
  batching 500 events per durable transaction fixed the loss and made the consumer faster.
- **My first broker test was wrong, and the numbers looked plausible anyway.** It killed Kafka every
  ~55 s, faster than Kafka recovers, so Kafka was down for most of the run and 74% of events were
  lost. Kafka's own logs showed it never reached "started" between kills. The test now waits until
  each broker serves again. The bad run is kept in `evidence/delivery/invalid/`, out of the results.

## 6. Running both systems: the dangerous failures are the quiet ones

Detail: [RESULTS.md section 7](RESULTS.md#7-two-systems-side-by-side-the-reverse-lane-b3-verified-2026-12-07).

- **A write conflict produces no error anywhere.** Both systems bump a record from v to v+1, each
  version guard drops the other's update, and every lane reports healthy throughput. Only the
  sink that sees the equal version can tell, so legacy-sync counts and parks conflicts.
- **Reconciliation by version misses lost updates.** On busy records the next write re-aligned
  both DBs within seconds, so comparing version and last writer showed nothing while modern
  changes were being lost. Parking the losing event is what preserves it; reconciliation catches
  the slower cases (S07).
- **Lag becomes conflicts.** During a crash test the forward lane fell ~46,700 events behind just
  as the batch job rewrote 5,000 legacy rows. The modern app kept writing on its stale copies, and
  161 records ended in same-version conflicts. With one writer, lag means stale reads; with two,
  it means lost or conflicting writes.
- **One failure mode turns into another.** Rejected reverse-lane events later looked like
  conflicts, once the legacy side updated the same records. Ground truth for S07 had to say so,
  or an agent citing the conflicts would be scored as right for the wrong reason.
- **The lab's own reset can create the incident it is checking for.** Re-syncing the DBs while
  events were in flight (first on the lane, then in the outbox) left a record diverged. Test
  harness code needs the same in-flight reasoning as the pipeline.


## 7. A version guard cannot tell a redelivery from a stale write

"Apply only if newer" makes redeliveries harmless, so it looks like the whole answer to
at-least-once delivery. On a lane with two writers it is not. A modern write made on a copy two
versions behind arrives older than the legacy row, which is exactly what a redelivery looks like,
so it was acknowledged and dropped. No error, no dead letter, and no way to count afterwards. That
also made one sentence in RESULTS ("nothing was lost") unverifiable; it is corrected there.

The fix uses two standard pieces, each answering one question:
- an inbox keyed by `event_id` answers "have I seen this event?";
- a `base_version` on the event answers "was it written against what I have?".

The reverse-lane crash test (15 kills, 5,246 events) then showed 0 lost and all 32 conflicts
parked. The general point: idempotency and concurrency control are different properties, and one
guard rarely gives both.
