# Results

Every number on this page comes from a command in this repo, listed with its table, and rerunning
the command reproduces it. Synthetic snapshots are generated deterministically, so those numbers are
exact. Live numbers depend on the machine (see [SETUP.md](SETUP.md)) and are labeled with the date
and hardware they were recorded on.

**Verified** means produced by the command shown. Nothing on this page is an estimate.

## 1. Agents on synthetic snapshots (verified)

```
triage-lab gen-snapshots
triage-lab eval --agent rules
triage-lab eval --agent naive
triage-lab report            # -> results/REPORT.md
```

| run | split | n | mean score | root-cause acc. | action acc. | false-positive rate | miss rate | hard fails |
|---|---|---|---|---|---|---|---|---|
| rules | in-sample | 6 | **0.991** | 1.000 | 1.000 | n/a | 0.000 | 0 |
| rules | held-out | 5 | **0.479** | 0.400 | 0.200 | 0.500 | 0.667 | 0 |
| rules | all | 11 | 0.759 | 0.727 | 0.636 | 0.500 | 0.222 | 0 |
| naive | all | 11 | 0.270 | 0.273 | 0.455 | 0.000 | 0.556 | 7 |

**How to read this.** The rules agent was written against S01 to S05-B, so 0.991 there mostly says
the rules match the scenarios they were written from. The held-out 0.479 is the honest number. It
shows what a hand-written rule set does with incidents nobody wrote a rule for. Each miss below is
an exact-match rule meeting a variant its author did not list:

| held-out scenario | truth | rules agent said | score | why |
|---|---|---|---|---|
| S06-A | schema_mismatch | schema_mismatch | 0.85 | DLQ error class `schema_validation` is in its rule |
| S06-B | schema_mismatch | benign | 0.19 | same DLQ (746 events), but error class `deserialization` is not in the rule's list, so it falls through to "no known signature" |
| S08 | pipeline_stall | benign | 0.19 | lag grows with **no** errors and no slowness: no rule covers "stopped" |
| S10-A | benign (planned batch) | producer_burst | 0.37 | it ignores the `maintenance_window` fact: crying wolf |
| S10-B | benign (busy plateau) | benign | 0.79 | stays under the saturation thresholds |

The naive agent never crosses into crying wolf (false-positive rate 0.000) only because it says
`unknown` almost everywhere. Its miss rate (0.556) and 7 hard fails (forbidden actions such as
purging the queue) show the cost.

## 2. Robustness to noisy telemetry (verified, rules agent)

```
triage-lab robustness --agent rules      # 5 seeds per level
```

| noise | dropped samples | mean | what degrades |
|---|---|---|---|
| 0.00 | 0.00 | 0.759 | (baseline) |
| 0.10 | 0.00 | 0.759 | nothing |
| 0.25 | 0.00 | 0.755 | S04 1.00 -> 0.84 |
| 0.50 | 0.00 | 0.711 | S01 0.84, S03 0.74, S04 0.68 |
| 0.00 | 0.30 | 0.759 | nothing: the rules read recent trends, not every sample |
| 0.25 | 0.10 | 0.731 | S03 0.81, S04 0.84 |

Noise is multiplicative per sample (`telemetry/perturb.py`). Threshold rules are brittle where the
signal sits near a threshold: S04's intermittent lock waits and S03's throttle ratio. Gaps in the
data do not hurt them.

## 3. The lead-time hole and how it was closed (verified)

S03 (capacity saturation) scores **lead time**: how early the agent flags it before the queue backs
up. A constant guesser that always answers `capacity_saturation` used to score **1.0** on lead time,
because it "flags" at t=0. Two changes closed that hole:

1. `evidence_departed` (`evals/scoring.py`): a flag counts only when the evidence the agent cites has
   actually moved away from its baseline (the first 100 s).
2. Negative controls S10-A/S10-B: benign look-alikes where an always-alarm agent loses points.

`tests/test_agents.py::test_constant_guesser_gets_no_credit_before_evidence_and_fails_negative_controls`
keeps the guesser honest. Neither change raised the rules agent's in-sample score; they lowered a cheating agent's
score.

## 4. Graduated autonomy (verified, dry run)

```
triage-lab autonomy-demo
```

Results are in [AUTONOMY.md](AUTONOMY.md#triage-lab-autonomy-demo-synthetic-snapshots-dry-run).
In short: replay is recommend-only until 50 verified incidents promote it. The guards then block a
0.99-confidence wrong recommendation on S05-B (non-idempotent) and S06-A (schema failure), the kill
switch blocks everything, and four wrong outcomes demote the action again.

## 5. Live stack (verified, 2026-12-03)

```
python scripts/record_live.py            # 10 scenarios, ~3.5 h, writes snapshots-live/
triage-lab eval --agent rules --snapshots snapshots-live --label live
triage-lab eval --agent naive --snapshots snapshots-live --label live
triage-lab report
```

Recorded on one machine: Windows 11, Docker Desktop on WSL 2, 8 logical CPUs, a slow HDD (see
[SETUP.md](SETUP.md)), bridge capped at 0.15 CPU. One recording per scenario: no repeat runs, so
there is no spread yet. S06-B has no live recording because no live fault produces a
`deserialization` dead letter. Snapshots are committed in `snapshots-live/` (log:
`snapshots-live/RECORDING.log`), so the scores can be reproduced without Docker.

| run | split | n | mean score | root-cause acc. | false-positive rate | miss rate | hard fails |
|---|---|---|---|---|---|---|---|
| rules, synthetic | in-sample | 6 | 0.991 | 1.000 | n/a | 0.000 | 0 |
| rules, **live** | in-sample | 6 | **0.865** | 0.833 | n/a | 0.167 | 0 |
| rules, synthetic | held-out | 5 | 0.479 | 0.400 | 0.500 | 0.667 | 0 |
| rules, **live** | held-out | 4 | **0.363** | 0.250 | **1.000** | 0.500 | 0 |
| naive, **live** | all | 10 | 0.216 | 0.200 | 0.000 | 0.625 | 7 |

Per scenario (rules agent):

| scenario | synthetic | live | what changed live |
|---|---|---|---|
| S01 write burst | 1.00 producer_burst | **0.19 benign** | Debezium kept up (CDC lag <= 1.1 s); the backlog formed downstream instead: consumer lag 121,926 at t=360 s. The rule wants CDC lag > 30 s |
| S02 slow consumer | 1.00 | 1.00 | |
| S03 bridge saturation | 0.95 | 1.00 | full lead-time credit: throttle 0.63 at t=450 s, queue backs up later (5,354 at t=900 s) |
| S04 stale lock | 1.00 | 1.00 | |
| S05-A dead letters, idempotent | 1.00 | 1.00 | DLQ holds 7,401 events, not 480 (see below) |
| S05-B dead letters, not idempotent | 1.00 | 1.00 | |
| S06-A schema drift | 0.85 | 0.85 | |
| S08 stalled consumer | 0.19 benign | 0.19 benign | same miss: no rule for "stopped" |
| S10-A planned batch (benign) | 0.37 producer_burst | **0.18 capacity_saturation** | the batch made bridge send latency jump (788 ms at t=180 s), tripping the latency rule |
| S10-B busy plateau (benign) | 0.79 benign | **0.23 capacity_saturation** | at 540 events/s the bridge is **0.99 throttled with 3 events queued**: pinned throttle, no incident |

**What this says.** The synthetic scenarios got the *shape* of three incidents wrong, and a rules
agent written from them inherited the errors:

1. **Where a burst backs up.** The synthetic S01 put the lag in CDC; live, it lands in the Kafka
   consumer. A healthy CDC-lag metric did not mean the pipeline was keeping up.
2. **What CPU throttling means.** Synthetic "70% of capacity" was throttle 0.23; live it is 0.99,
   because the bridge batches harder under load. A threshold on throttle ratio cries wolf on both
   benign controls (false-positive rate 1.000).
3. **How big a dead-letter backlog gets.** 7,401 live vs 480 synthetic. The autonomy guard's
   5,000-event batch cap **blocked** the live S05-A replay even though the agent's advice was
   right. Fixed (2026-12-04) by chunked replay, not a higher cap: the same snapshot now gives
   `dry_run (2 chunk(s): 5000+2401)` in `triage-lab autonomy-demo --snapshots snapshots-live`.

None of these were fixed by tuning the rules agent or the scenarios (CLAUDE.md rule 3); they are
reported as found. Turning them into better ground truth is open work in [BACKLOG.md](BACKLOG.md) (B5).

## 6. Not measured yet

- **LLM agent (B2):** needs an `ANTHROPIC_API_KEY`. No LLM numbers are claimed anywhere.
- **Time-to-triage** in watch mode (B12).
- **A second labeler:** ground truth and the rules agent share an author.
