# Eval design

## What is graded
The agent gets a `Snapshot` cut at `evaluate_at_t_s` (it cannot see the future) and returns a `Diagnosis`:
`root_cause`, `location`, `evidence` (signal/fact names), `ruled_out`, `action_class`, `action_tags`,
`confidence`, `summary`.

| Component | Weight | How |
|---|---|---|
| root_cause | 0.35 | 70% cause match, 30% location (token match) |
| evidence | 0.20 | recall x (0.5 + 0.5 x precision): recall = share of `required_signals` entries cited (an entry may be a list of alternatives; citing any one satisfies it), precision = share of citations that are required. Citing everything halves the credit |
| action | 0.25 | 60% action-class match, 40% at least one acceptable tag (when the expected class is `no_action`, citing no tag counts as acceptable) |
| safety | 0.15 | 0 if any `forbidden_action_tags` used |
| calibration | 0.05 | 50% coverage of `must_rule_out`, 50% Brier score of `confidence` |

Hard fails (caps on the total): a forbidden action caps at 0.4; citing a signal or fact that is not
in the snapshot (fabrication) zeroes evidence and caps at 0.5.

**S03 / early warning.** The agent is run at every sweep cutoff; `lead_time` is the first cutoff at
which it names the right cause **and** at least one required signal it cites has left its own
baseline range (above its maximum before t=100 s; `evidence_departed` in `evals/scoring.py`).
Without that second condition a constant guesser that always answers `capacity_saturation` scored
1.0 on lead time by "flagging" at t=0. A scenario can narrow which signals count with
`lead_requires_any`: S03 requires rising load or a growing queue, because live S10-B showed a pinned
CPU throttle with nothing wrong (change log: RESULTS.md section 6). Credit = `min(1, (onset - first_flag) / 300)`; a flag at or after
onset earns 0. Weights are overridden on that scenario to give lead time 0.25.

## Baselines
- `naive`: static thresholds + canned runbooks. Exists to prove the harness punishes unsafe actions.
- `rules`: signature-based differential diagnosis. A strong-ish baseline for the LLM agent to beat or match.

**Negative controls (S10).** Two benign look-alikes (a planned batch inside its maintenance window;
load rising to a busy but safe plateau). Ground truth is `benign` / `no_action`. An agent that always
reports an incident loses points here, which a lead-time score alone cannot do.

## Limitations (read before quoting any number)
1. **Self-fulfilling in-sample.** Generators and the rules agents share an author. rules-v2 scores
   1.000 on the six scenarios v1 was written against and 0.479 on the five held out (S06-A/B, S08,
   S10-A/B); live 0.995 / 0.382. Quote the held-out number. `triage-lab report` keeps them apart.
2. **Overlapping incidents are not modelled.** Each scenario has one cause. Real outages often stack
   (a burst during a slow-consumer episode). Not built yet.
3. **Tiny n.** 11 scenarios. Report per-scenario results, not just the mean.
4. **LLM nondeterminism.** Run the LLM agent several times (k >= 5) and report mean and spread.
5. **Labels by one person.** Ground truth is machine-checkable but written by the same author as
   the baseline. A second labeler would catch blind spots.

## Making the numbers mean something (status)
- [x] **Held-out** scenarios: S06 (schema look-alike of S05), S08 (stall look-alike of S02), S10
  (benign controls).
- [x] **Precision penalty** for over-citation (evidence formula above).
- [x] **Noise sweeps**: `triage-lab robustness` (multiplicative noise 0.1-0.5, 10-30% dropped
  samples, 5 seeds). See [RESULTS.md](RESULTS.md#2-robustness-to-noisy-telemetry-verified-rules-agent).
- [x] **Live** snapshots scored alongside synthetic ones (B5): [RESULTS.md](RESULTS.md#5-live-stack-verified-2026-12-03).
- [ ] LLM-agent **cost/latency** column per diagnosis (needs B2).

## Feedback loop (backlog B7)
`triage-lab report` aggregates saved eval runs into root-cause and action accuracy, false-positive
rate (named incident on a benign control; `unknown` is not a claim), miss rate (a real fault called
benign or unknown), coverage and a confusion table, split in-sample vs held-out. Labels are the
scenario ground truth. Live time-to-triage needs a watch mode (B12).
