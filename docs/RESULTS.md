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

## 5. Live stack (B5)

Live recordings come from the Docker stack ([SETUP.md](SETUP.md)) with `scripts/record_live.py`,
then `triage-lab eval --snapshots snapshots-live --label live`.

**Status:** in progress. This section is filled from `results/rules-live.json` once the full live
set is recorded; until then no live score is claimed. Calibration findings already made live
(bridge CPU limit, ramp shape, the slow-disk fsync) are in [LESSONS.md](LESSONS.md) and
[ARCHITECTURE.md](ARCHITECTURE.md).

## 6. Not measured yet

- **LLM agent (B2):** needs an `ANTHROPIC_API_KEY`. No LLM numbers are claimed anywhere.
- **Time-to-triage** in watch mode (B12).
- **A second labeler:** ground truth and the rules agent share an author.
