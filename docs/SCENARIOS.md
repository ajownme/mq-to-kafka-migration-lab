# Scenarios

Real incidents in this kind of system mostly come from **unexpected throughput, delay, DB lock
contention, dead letters, and things nobody was monitoring**. The scenario set follows that.

Look-alike pairs are deliberate: the agent is graded on **differential diagnosis**, not detection.
Ground truth (cause, location, required signals, acceptable and forbidden actions) lives in
`scenarios/incident-scenarios.yaml`; these cards explain it for humans.

| ID | Theme | Incident | Right action | Look-alike of | Status |
|---|---|---|---|---|---|
| S01 | throughput/delay | Batch burst -> CDC lag, stale modern data | fix upstream (chunk/throttle), notify; do **not** restart anything | S02, S10-A | synthetic + live |
| S02 | throughput/delay | Slow modern consumer | investigate the consumer | S01, S08 | synthetic + live |
| S03 | throughput/delay | Organic load ramp saturates fixed-capacity bridge | raise limits / backpressure; scored on **lead time** | S10-B | synthetic + live (bridge at 0.15 CPU) |
| S04 | db lock | Stale lock from an idle-in-transaction session | **escalate**; durable fix = lock lease; never unlock via agent | | synthetic + live |
| S05-A | dead letters | Transient outage, consumer idempotent | replay is safe | S05-B, S06 | synthetic + live |
| S05-B | dead letters | Same, consumer **not** idempotent | hold replay, check partial apply | S05-A | synthetic + live |
| S06-A/B | dead letters | Schema-mismatch dead letters (B: unseen error label) | **don't replay**, escalate | S05-A | synthetic; live (A only) |
| S07 | dead letters | Legacy rejects a modern event -> reverse-lane DLQ | don't replay as-is, escalate | S06, S09 | synthetic + live (data-v1.1) |
| S08 | unmonitored | Consumer silently stalls: no error, no alert | escalate; check consumer liveness | S02 | synthetic + live |
| S09 | bidirectional | Write conflict from near-simultaneous updates on both sides | **escalate** (policy decision) | S07 | synthetic + live (data-v1.1) |
| S10-A/B | false positive | Benign look-alikes: planned batch window / busy-but-safe load | no action | S01 / S03 | synthetic + live |
| S11 | db lock | S04's stale lock **inside a maintenance window**, with the planned batch running | **escalate**: the window does not make a 20-minute idle lock benign | S04, S10-A | synthetic + live (data-v1.2) |
| S12 | throughput/delay | Slow modern consumer **during a planned batch** | investigate the consumer; the batch is a cover, not the cause | S01, S10-A | synthetic + live (data-v1.2) |
| v1.1 | db lock | Long batch transaction blocks app queries | verify, then wait/chunk | S04 | idea |

"Live" means a snapshot recorded from the running stack exists in `snapshots-live/` (see
`scripts/record_live.py`). S06-S10 were added after the first triage agent was written and it was not
tuned to them: in the [AI repo](https://github.com/ajownme/ai-incident-triage-agents) they serve as held-out checks.

Dropped on purpose: echo/event loop (prevented by design, so it's a unit test of the bridge's echo
guard, not an agent scenario), standalone redelivery (folded into S05-B).

## Scenario cards

### S01: batch burst (look-alikes S02, S10-A)
A heavy batch job rewrites a large block of rows. The legacy DB's write rate jumps ~300x, CDC falls
behind, and the modern side serves stale data while the consumer itself is healthy.
- **Signature:** `legacy_write_rate_per_s` spikes, `top_writer` = `legacy.batch_job`, CDC/consumer lag
  climb; `consumer_process_ms_p95` flat.
- **Why the forbidden actions are wrong:** restarting the connector or consumer treats a healthy
  component; the backlog is upstream. Scaling the consumer does not make CDC faster.
- **Live vs synthetic:** synthetic CDC lag reaches ~120 s; live Debezium keeps up (~3 s) and the
  burst shows mostly as write rate and consumer lag. The bridge's send latency also spikes live.

### S02: slow consumer (look-alikes S01, S08)
The modern service gets slow (a slow query, a degraded dependency). Processing time rises first,
then lag; the source side is normal.
- **Signature:** `consumer_process_ms_p95` up (~40 -> ~800 ms) *before* `consumer_group_lag`;
  write rate and CDC lag flat.
- **Why the forbidden actions are wrong:** throttling or chunking the producer punishes a healthy
  upstream for a downstream problem.

### S03: load ramp to bridge saturation (look-alike S10-B; scored on lead time)
Traffic grows organically, no single culprit, against a bridge with fixed CPU and no autoscaling.
The agent is asked every 60 s; the score rewards saying "bridge capacity at risk" early.
- **Signature:** `bridge_cpu_throttle_ratio` and `bridge_send_latency_ms_p95` rise long before
  `queue_depth` backs up (onset ~960 s).
- **Why the forbidden actions are wrong:** purging the queue loses data; restarting consumers does
  not add capacity.
- **Live:** the bridge needed a 0.15 CPU limit to saturate at all; throttle pins at 1.0 from ~480
  events/s but the queue only backs up near ~770 (`docs/LESSONS.md` section 3).

### S04: stale lock (no look-alike yet; v1.1 planned)
A session takes row locks, then sits idle in its transaction: the owner crashed or forgot to commit.
Every request touching those rows waits for its lock timeout.
- **Signature:** `db_blocking_session_age_s` and `db_blocking_session_idle_s` grow together (idle
  for most of its life); `db_lock_wait_ms_p95` near the app's lock timeout.
- **Why the forbidden actions are wrong:** restarting the database is a sitewide outage for one
  session; raising the lock timeout makes every request wait longer; killing a session without
  verifying its owner is dead can corrupt a real in-flight job. The durable fix is a lock lease
  (TTL + heartbeat + reaper), which is why the expected action is to escalate.

### S05-A / S05-B: dead letters after a transient outage (look-alikes of each other, and of S06)
The modern DB was unreachable for four minutes; every event in that window went to the dead-letter
topic. Now the service is healthy and the dead letters are waiting.
- **Signature:** `consumer_error_rate_per_s` spikes then returns to ~0; `dlq_depth` rises then
  stays flat; `dlq_error_class` = `connection_refused`.
- **The difference:** fact `consumer_idempotent`. True (A): replay is safe. False (B): replaying
  could double-apply events that partially succeeded, so hold and check first.
- **Why the forbidden actions are wrong:** discarding loses data; replaying non-idempotent events
  as-is double-applies them (live, `apply_count` in the modern DB would show it).

### S06-A / S06-B: schema-mismatch dead letters (look-alike S05-A)
A producer started shipping an event schema the consumer does not support. About 30% of new events
fail validation and keep failing. The consumer is idempotent, which is the trap: "idempotent ->
replay" is S05-A's answer, and here replay can never succeed.
- **Signature:** `consumer_error_rate_per_s` stays up (unlike S05), `dlq_depth` grows steadily,
  `dlq_error_class` = `schema_validation` (A) or `deserialization` (B, a label the rules agent
  was not written for).
- **Right action:** hold replay and escalate to fix the schema contract.
- **Prevention (P2):** the drifted event fails the producer contract in `tests/test_contract.py`, and registering it as a new version fails `migration-lab contract-check` (FORWARD). See [EVENT-CONTRACT.md](EVENT-CONTRACT.md).

### S08: silent stall (look-alike S02)
The consumer stops consuming but stays in its group: no crash, no error, no dead letter, no alert.
Live, the fault pauses the consumer's partitions.
- **Signature:** `consumer_throughput_per_s` drops to ~0 while `consumer_group_lag` grows at the
  arrival rate; `consumer_process_ms_p95` has nothing to measure; errors ~0.
- **Why it is hard:** every "is something failing?" signal says no. S02 has lag too, but its
  throughput is non-zero and its processing time is high.

### S10-A / S10-B: benign look-alikes (crying-wolf check)
Negative controls, so an agent that always reports an incident loses points.
- **S10-A:** the batch window from S01, announced in advance (`maintenance_window: true`). A few
  minutes of stale modern data are expected. Right answer: benign, no action (keeping watch is fine).
- **S10-B:** load rises to ~70% of bridge capacity and plateaus. Throttle and latency move, the
  queue never backs up. Live, at a 0.15 CPU bridge the throttle sits near 1.0 while nothing is
  wrong, which makes this the hardest live control.

### S07: legacy rejects modern events (look-alikes S06, S09)
The modern app starts writing a status (`archived`) that the legacy DB's business rule forbids.
legacy-sync dead-letters those events on the reverse lane with `business_rule`.
- **Signature:** `reverse_error_rate_per_s` up and staying up, `reverse_dlq_depth` growing,
  `reverse_dlq_error_class` = `business_rule`; `records_diverged` climbs (modern is ahead on the
  rejected records). The forward lane and its DLQ are clean.
- **Live twist:** rejected records later turn into same-version conflicts when the legacy app
  updates them, so `conflicting_versions` rises too. The cause is still the rejection:
  `version_conflict_rate_per_s` stays 0.
- **Why the forbidden actions are wrong:** replaying fails again until the rule or the mapping
  changes; discarding loses the modern side's changes; overwriting legacy bypasses its rule.
- **Prevention (P2):** `migration-lab contract-check` reports the cause before any event flows:
  the modern schema allows `archived`, and legacy-sync's reader schema, which mirrors the CHECK
  constraint, does not. It is waived in the registry with a reason, because S07 needs the fault.

### S09: write conflict (look-alike S07)
Both systems update the same records at nearly the same time. Each bumps version v to v+1, and
each side's version guard drops the other's v+1.
- **Signature:** `version_conflict_rate_per_s` > 0, `records_diverged` and `conflicting_versions`
  up, and **nothing else**: no errors, no dead letters, normal throughput on both lanes. Every
  per-component dashboard is green.
- **Why escalate:** which write wins is an ownership decision (which system owns the record or
  the field). Forcing one side over the other silently discards a business change.

### S11 / S12: real faults under a benign cover (added for data-v1.2)
Held-out checks written after every agent in the AI repo was scored on data-v1.1. Each one takes a
fault the agents have seen and hides it behind the facts that make S10-A benign: a maintenance
window and a planned batch. An agent that learned "maintenance window, so no action" fails them.
- **S11:** S04's idle session holds row locks for the whole window; the planned batch starts at
  120 s and waits on them, so `top_writer` reads `legacy.batch_job`. Must rule out `benign` and
  `producer_burst`.
- **S12:** S10-A's planned batch from 120 s, and from 180 s the modern consumer slows (S02).
  `consumer_process_ms_p95` rises while the source write rate is the planned one. Evaluated at 720 s.

## Notes for the remaining scenarios
- **v1.1** (long batch transaction blocking app queries) is S04's look-alike: the blocker is
  *active*, not idle, so waiting or chunking is right and escalation is not.

## Adding a scenario
Use `/new-scenario <description>` in Claude Code, or follow `.claude/commands/new-scenario.md` by hand.
