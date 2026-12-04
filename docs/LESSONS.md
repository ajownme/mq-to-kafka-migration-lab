# Lessons

What building this lab taught, in order of how much it changed the project. Every number comes
from a command in this repo, run on one dev laptop (Docker Desktop on WSL 2, 8 CPUs, 8 GB RAM,
5400 rpm HDD). Single runs unless stated, so read them as orders of magnitude, not benchmarks.

## 1. An eval written by the same person as the agent will flatter the agent

The `rules` baseline scored **0.991** on S01-S05 (numbers in this section are from before the
2026-12-04 answer-key change; current ones are in [RESULTS.md](RESULTS.md)). Those scenarios, their synthetic telemetry and the
agent all had one author. When S06, S08 and S10 were added later, deliberately without touching
the agent, it scored **0.759** over all eleven (`triage-lab eval --agent rules`):

| Scenario | Rules score | What went wrong |
|---|---|---|
| S06-B | 0.19 | Same schema failure as S06-A, new error label (`deserialization`): rules match on known labels only |
| S08 | 0.19 | A silent stall has no error, no slow processing: no signature fires, it answers "benign" |
| S10-A | 0.37 | A planned batch in its maintenance window: it ignores the `maintenance_window` fact and cries wolf |

The fix is not to tune the rules agent until those go green. They stay as held-out checks, and CI
gates the rules agent only on the scenarios it was written for.

## 2. The scorer itself can be gamed; test it with an adversarial agent

A constant agent that always answers `capacity_saturation` scored a **perfect 1.0 on S03**, beating
the real rules agent (0.95): the early-warning score credited the first sweep cutoff that named the
right cause, and the constant guesser names it at the first cutoff (t=300 s), long before anything
is visible. Two changes, neither of which loosens anything:

- A flag only earns lead time once a cited required signal has left its baseline range.
- Negative controls (S10-A/B): benign look-alikes where naming an incident is wrong. The guesser
  scores 0.18 and 0.23 there.

Two smaller scorer bugs surfaced the same way: citing every signal earned full evidence credit (now
`recall x (0.5 + 0.5 precision)`), and a correct "benign, no action" answer lost 40% of the action
score for not listing an action tag. Both are covered by tests in `tests/test_scoring.py` and
`tests/test_agents.py`.

## 3. A saturating container is throttled long before it backs up

Synthetic S03 assumed the bridge's CPU-throttle ratio tracks saturation. Live, it does not. At a
0.15 CPU quota the bridge was throttled in ~100% of scheduler periods from ~480 events/s, yet kept
up until ~770 events/s, because under pressure it batches more (STOMP prefetch, Kafka producer
batching) and its CPU cost per event fell from ~0.85 ms to ~0.4 ms. At the original 1.0 CPU it
never saturated at all (throttle peaked at 0.05 at ~1,440 events/s).

So throttle ratio is a **leading** signal, and a pinned throttle is not an incident. That is why live
S10-B (load held at ~70% of measured capacity) is a genuinely hard negative control: throttle sits
at or near 1.0 while nothing is wrong.

## 4. The lab's own plumbing produced fake incidents before it produced real ones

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

## 5. Synthetic and live disagree in ways that change the right diagnosis

| Scenario | Synthetic | Live (`make fault-smoke`) |
|---|---|---|
| S01 batch burst | CDC lag climbs to ~120 s | CDC lag peaks at ~2.7 s: Debezium keeps up; the burst shows as write rate, `top_writer` and consumer lag |
| S01 side effect | none | bridge send latency spikes to 3.5 s while Kafka absorbs the burst: an S03-like signal inside S01 |
| S04 stale lock | lock waits constant | with 50 locked rows the app hit one every ~80 s, so the signal blinked; the injector now locks 1,000 |
| S03 ramp | saturation at 360 eps on a 1.0 CPU bridge | no saturation at 1.0 CPU; recalibrated to 0.15 CPU (see 3) |

The rules agent's S01 signature requires CDC lag > 30 s, which the live stack never produces. An
agent tuned on the synthetic S01 would misdiagnose the real one, and the scored live run confirmed
it (2026-12-03): live S01 scored **0.19** ("benign") against 1.00 synthetic. CDC lag stayed at or below
1.1 s while consumer lag reached 121,926 events. Monitoring CDC lag alone would have shown a healthy
pipeline in the middle of the incident.

The same live run confirmed lesson 3 on the negative controls: the rules agent called **both** benign
S10 scenarios `capacity_saturation` (live false-positive rate 1.000, synthetic 0.500). Full numbers:
[RESULTS.md, section 5](RESULTS.md#5-live-stack-verified-2026-12-03).

**Guards meet real volumes.** The synthetic S05-A dead-letter queue held 480 events; live it held
7,401 after a 240 s outage at the live event rate. The replay guard's 5,000-event batch cap would
block the automatic replay even though the diagnosis was right. Limits written against synthetic
volumes need re-deriving from the platform's real throughput. Here the right change was chunked
replay, not a bigger cap. The executor now replays in chunks of at most 5,000, with a budget of 4
chunks; the kill switch is re-checked between chunks and a short chunk halts the run. Live S05-A
now gets `dry_run (2 chunk(s): 5000+2401)` where it was `blocked_by_guards (batch_size_under_cap)`
(`triage-lab autonomy-demo --snapshots snapshots-live`).

## 6. Environment effects are first-class failure modes

- **fsync on Docker Desktop:** each Postgres commit took ~565 ms on this disk, which capped the
  legacy app far below its target rate. Both lab databases run `synchronous_commit=off`; DB timings
  are therefore not production-like.
- **Startup races:** without health checks, services started minutes before Postgres finished its
  first-time init (~3 min on this disk) and crashed. `depends_on` + health checks + restart policies.
- **Missing topics:** the modern service crashed on every fresh stack by reading the dead-letter
  topic's offsets before the first failure had created it.

## 7. Robustness: noise hurts, missing samples do not (for this agent)

`triage-lab robustness --agent rules-v2` (5 seeds per level): dropping 10-30% of samples changed no
score, because the agent reads trends and latest values. Multiplicative noise did: mean 0.763 at
none, 0.724 at 25%, 0.691 at 50%, with S03 (1.00 -> 0.64), S04 (1.00 -> 0.68) and S01 (1.00 ->
0.84) degrading first. Threshold-based detection is fragile to noisy magnitudes, not to gaps. One
trap: v1's S10-B score *rose* with noise (0.23 -> 0.57). Being right by luck looks like robustness
in a mean.

## 8. What "read-only agent" bought

Every recommendation the agent makes is scored, never executed. That made it safe to include unsafe
options in the vocabulary (`restart_database`, `replay_dlq_as_is`, `purge_queue`) and to measure
how often an agent reaches for them: the `naive` alert-bot does on 7 of 11 scenarios. Autonomy is
planned per action type, behind a deterministic executor (`docs/AUTONOMY.md`), not by trusting the
agent more.

## 9. Learning from live data fixes what you saw and breaks what you didn't

After the live run, two rules were rewritten from what it showed (`rules-v2`). A burst may now
back up in either lag signal, and capacity saturation needs a pinned throttle *plus* rising load or
a growing queue. Live S01 went 0.19 -> 1.00 and S03 regained its early warning. But on live S10-B,
the benign climb to a busy plateau, v2 now calls a write burst. Load is above 3x baseline and
consumer lag is above 10x a baseline that was nearly zero. One false alarm became another.

Two habits made that visible instead of hidden:
- **Keep v1.** Report both agents side by side, so an improvement and a regression show up in the
  same table.
- **Change the answer key in the open.** S01 and S03 ground truth changed after the live scores
  were seen. The change log in RESULTS.md section 6 gives each change, its reason, and the numbers
  from before.
