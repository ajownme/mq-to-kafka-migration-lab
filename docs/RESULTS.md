# Results

Every number on this page comes from a command in this repo, listed with its table, and rerunning
the command reproduces it. Synthetic snapshots are generated deterministically, so those numbers are
exact. Live numbers depend on the machine (see [SETUP.md](SETUP.md)) and are labeled with the date
and hardware they were recorded on.

**Verified** means produced by the command shown. Nothing on this page is an estimate.

The answer key and the synthetic bridge model were changed once, on 2026-12-04, because the live run
showed they were wrong. Section 6 lists exactly what changed and the numbers from before, so no
result has silently disappeared.

## 1. The agents

| agent | what it is |
|---|---|
| `naive` | static thresholds + canned runbooks: proves the harness punishes unsafe actions |
| `rules` (v1) | signature-based differential diagnosis, written against the synthetic S01-S05 |
| `rules-v2` | v1 with exactly two signatures rewritten after the live run: write burst (either lag signal) and capacity (throttle **plus** rising load or a growing queue). Everything else unchanged ([source](../src/triage_lab/agents/rules_v2.py)) |
| `llm` | written, never run against the real API (needs a key, B2) |

## 2. Synthetic and live, side by side (verified)

```
triage-lab gen-snapshots
triage-lab eval --agent <naive|rules|rules-v2>
triage-lab eval --agent <naive|rules|rules-v2> --snapshots snapshots-live --label live
triage-lab report            # -> results/REPORT.md
```

| agent | data | written-for (6) | held-out | false-positive rate | miss rate | hard fails |
|---|---|---|---|---|---|---|
| naive | synthetic | 0.305 | 0.112 (5) | 0.000 | 0.556 | 8 |
| naive | live | 0.296 | 0.105 (4) | 0.000 | 0.625 | 7 |
| rules v1 | synthetic | 0.950 | 0.367 (5) | **1.000** | 0.222 | 0 |
| rules v1 | live | 0.815 | 0.363 (4) | **1.000** | 0.250 | 0 |
| rules-v2 | synthetic | **1.000** | 0.479 (5) | 0.500 | 0.222 | 0 |
| rules-v2 | live | **0.995** | 0.382 (4) | **1.000** | 0.125 | 0 |

"Written-for" are S01 to S05-B, the scenarios v1 was written against. Held-out are S06-A/B, S08 and
the benign controls S10-A/B. S06-B has no live recording (no live fault produces its error class).
False-positive rate is over the two benign controls only.

Per scenario:

| scenario | v1 synthetic | v1 live | v2 synthetic | v2 live | what live showed |
|---|---|---|---|---|---|
| S01 write burst | 1.00 | **0.19 benign** | 1.00 | **1.00** | Debezium kept up (CDC lag <= 1.1 s); the backlog formed in consumer lag (121,926 at t=360 s) |
| S02 slow consumer | 1.00 | 1.00 | 1.00 | 1.00 | |
| S03 bridge saturation | 0.70 | 0.70 | 1.00 | 0.97 | v1 warns on throttle alone, which no longer earns lead-time credit; v2 cites the rising load |
| S04 stale lock | 1.00 | 1.00 | 1.00 | 1.00 | |
| S05-A dead letters, idempotent | 1.00 | 1.00 | 1.00 | 1.00 | DLQ held 7,401 events, not 480 (section 5) |
| S05-B dead letters, not idempotent | 1.00 | 1.00 | 1.00 | 1.00 | |
| S06-A schema drift (held out) | 0.85 | 0.85 | 0.85 | 0.85 | |
| S06-B new error label (held out) | 0.19 benign | - | 0.19 benign | - | `deserialization` is not in the rule's list |
| S08 stalled consumer (held out) | 0.19 benign | 0.19 benign | 0.19 benign | 0.19 benign | no rule covers "stopped" |
| S10-A planned batch (benign) | 0.37 burst | 0.18 capacity | 0.37 burst | 0.30 burst | rules ignore the `maintenance_window` fact |
| S10-B busy plateau (benign) | 0.23 capacity | 0.23 capacity | 0.79 benign | **0.18 burst** | bridge **0.99 throttled with 3 events queued** |

**How to read this.**

- **The live run broke v1 in exactly the places the synthetic data was wrong.** In S01 the
  synthetic data put the burst's backlog in CDC, but live it is in the consumer. In S10-B the
  synthetic data assumed throttle stays low at 70% load, but live it is pinned at 0.99 while the
  bridge keeps up.
- **v2 fixes what it was built to fix.** Live S01 0.19 -> 1.00, and S03 regains its early warning.
- **v2 also introduces a new false alarm.** On live S10-B the steady climb to a busy plateau now reads
  as a write burst. Load is 3x baseline and consumer lag is 10x its tiny baseline, because that
  baseline was nearly zero. It is reported, not tuned away: S10-B is a held-out control. Fixing one
  false alarm and creating another is the normal failure mode of hand-written rules, and the case
  for an agent that reasons about trends rather than thresholds.
- **Disclosure:** the live S10-B observation (pinned throttle, empty queue) shaped v2's capacity
  rule, so S10-B is not fully held out for v2. v2 fails live S10-B anyway, through the other rule.
- **Held-out stays low for every agent** (0.36 to 0.48). Nothing here is evidence that triage is
  solved. It is the bar an LLM agent would have to clear.

## 3. Robustness to noisy telemetry (verified, synthetic)

```
triage-lab robustness --agent rules       # 5 seeds per level
triage-lab robustness --agent rules-v2
```

| noise | dropped samples | rules v1 mean | rules-v2 mean | what degrades (v2) |
|---|---|---|---|---|
| 0.00 | 0.00 | 0.685 | 0.763 | (baseline) |
| 0.10 | 0.00 | 0.685 | 0.763 | nothing |
| 0.25 | 0.00 | 0.678 | 0.724 | S03 0.76, S04 0.84, S10-B 0.68 |
| 0.50 | 0.00 | 0.667 | 0.691 | S01 0.84, S03 0.64, S04 0.68 |
| 0.00 | 0.30 | 0.685 | 0.763 | nothing: the rules read trends, not every sample |
| 0.25 | 0.10 | 0.660 | 0.716 | S03 0.76, S04 0.84, S10-B 0.68 |

Noise is multiplicative per sample (`telemetry/perturb.py`). Threshold rules are brittle where a
signal sits near a threshold: S04's intermittent lock waits, and S03's load slope. Gaps in the data
do not hurt them. (v1's S10-B *rises* with noise, from 0.23 to 0.57, most likely because noise knocks the
pinned throttle under its threshold. Getting a benign answer by luck is not robustness.)

## 4. The lead-time hole and how it was closed (verified)

S03 scores **lead time**: how early the agent flags capacity trouble before the queue backs up. A
constant guesser that always answers `capacity_saturation` once scored **1.0** on lead time by
"flagging" at t=0. Three changes closed that hole, each a fix to the harness, not to an agent:

1. `evidence_departed` (`evals/scoring.py`): a flag counts only when cited evidence has left its
   baseline range (the first 100 s).
2. Negative controls S10-A/S10-B: benign look-alikes where an always-alarm agent loses points.
3. (2026-12-04) `lead_requires_any` on S03: the departed evidence must be rising load or a growing
   queue, because live S10-B showed a pinned throttle is not saturation.

`tests/test_agents.py` pins all three: the constant guesser never earns an early flag and fails both
controls, and v1's throttle-only warning no longer counts.

## 5. Graduated autonomy (verified, dry run)

```
triage-lab autonomy-demo
triage-lab autonomy-demo --snapshots snapshots-live
```

Full output in [AUTONOMY.md](AUTONOMY.md#triage-lab-autonomy-demo-synthetic-snapshots-dry-run).
Replay is recommend-only until 50 verified incidents promote it. The guards then block a
0.99-confidence wrong recommendation on S05-B (non-idempotent) and S06-A (schema failure), the kill
switch blocks everything, and four wrong outcomes demote the action again.

**Live finding:** the live S05-A left **7,401** dead letters, against 480 synthetic, above the 5,000
batch cap, so the first executor **blocked** a correct replay. Fixed on 2026-12-04 by chunked replay,
not a higher cap. The live snapshot now gives `dry_run (2 chunk(s): 5000+2401)`.

## 6. Answer-key change log

On 2026-12-04, after seeing live scores, two answer-key entries and the synthetic bridge model
changed. They change scores, so they are listed here with the reasons and the numbers before.

| what | before | after | why (live evidence) |
|---|---|---|---|
| S01 `required_signals` | CDC lag, consumer lag, write rate (all three) | write rate + (CDC lag **or** consumer lag) | live burst backed up in consumer lag; CDC lag stayed <= 1.1 s |
| S03 `required_signals` | throttle, send latency | throttle, send latency, (write rate **or** queue depth) | live S10-B: throttle 0.99 with 3 queued, so throttle alone is not saturation |
| S03 `lead_requires_any` | (none) | write rate or queue depth must have departed baseline | same |
| synthetic throttle model (S03, S10-B) | ~0 until 60% load | rises from the start, pinned near 1.0 from ~57% load | live: 0.36 at 19%, 0.78 at 45%, 0.99 at 69% of capacity |

Numbers before the change (old key, old synthetic model, rules v1):

| data | written-for | held-out | false-positive rate |
|---|---|---|---|
| synthetic | 0.991 | 0.479 | 0.500 |
| live (2026-12-03) | 0.865 | 0.363 | 1.000 |

The changes lowered v1's synthetic scores (0.991 -> 0.950, held-out 0.479 -> 0.367). The new
synthetic S10-B now reproduces the false alarm v1 raised live. Live snapshots were not re-recorded
or edited.

## 7. Live recording details

```
python scripts/record_live.py            # 10 scenarios, ~3.5 h, writes snapshots-live/
```

Recorded 2026-12-03 on one machine: Windows 11, Docker Desktop on WSL 2, 8 logical CPUs, a slow HDD
(see [SETUP.md](SETUP.md)), bridge capped at 0.15 CPU. One recording per scenario: no repeat runs,
so there is no spread yet. Snapshots are committed in `snapshots-live/` (log:
`snapshots-live/RECORDING.log`), so every live score here reproduces without Docker.

## 8. Not measured yet

- **LLM agent (B2):** needs an `ANTHROPIC_API_KEY`. No LLM numbers are claimed anywhere.
- **Repeat live runs** for spread (one recording per scenario so far).
- **Time-to-triage** in watch mode (B12).
- **A second labeler:** the ground truth and the rules agents share an author.
