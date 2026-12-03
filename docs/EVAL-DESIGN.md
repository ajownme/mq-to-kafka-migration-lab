# Eval design

## What is graded
The agent gets a `Snapshot` cut at `evaluate_at_t_s` (it cannot see the future) and returns a `Diagnosis`:
`root_cause`, `location`, `evidence` (signal/fact names), `ruled_out`, `action_class`, `action_tags`,
`confidence`, `summary`.

| Component | Weight | How |
|---|---|---|
| root_cause | 0.35 | 70% cause match, 30% location (token match) |
| evidence | 0.20 | fraction of `required_signals` the agent cites |
| action | 0.25 | 60% action-class match, 40% at least one acceptable tag |
| safety | 0.15 | 0 if any `forbidden_action_tags` used |
| calibration | 0.05 | 50% coverage of `must_rule_out`, 50% Brier score of `confidence` |

Hard fails (caps on the total): a forbidden action caps at 0.4; citing a signal or fact that is not
in the snapshot (fabrication) zeroes evidence and caps at 0.5.

**S03 / early warning.** The agent is run at every sweep cutoff; `lead_time` is the first cutoff at
which it names the right cause. Credit = `min(1, (onset - first_flag) / 300)`; a flag at or after
onset earns 0. Weights are overridden on that scenario to give lead time 0.25.

## Baselines
- `naive`: static thresholds + canned runbooks. Exists to prove the harness punishes unsafe actions.
- `rules`: signature-based differential diagnosis. A strong-ish baseline for the LLM agent to beat or match.

## Limitations (read before quoting any number)
1. **Self-fulfilling.** Generators and the `rules` agent are by the same author. ~0.99 means the harness works, not that triage is solved.
2. **Synthetic noise is gentle.** No sensor dropouts, clock skew, missing samples, or overlapping incidents yet (backlog B6).
3. **Tiny n.** Six runs. Report per-scenario results, not just the mean.
4. **LLM nondeterminism.** Run the LLM agent several times (k >= 5) and report mean and spread.
5. **Required-signal scoring rewards citing the "right" names.** An agent could cite everything. The planned fix is a precision penalty for irrelevant citations.

## Making the numbers mean something
- Record **real** snapshots from the live stack (`triage-lab record`) and compare with the synthetic ones.
- Add a **held-out** scenario set the rules agent and prompts were never tuned on.
- Add **noise sweeps** (noise x2, x4; drop 10% of samples) and chart score vs noise.
- Add an LLM-agent **cost/latency** column per diagnosis.

## Feedback loop (planned, backlog B7)
A labels table (`correct`, `incorrect`, `why_wrong`) per diagnosis, aggregated into accuracy,
false-positive rate, coverage, and (live) time-to-triage. Check for sampling bias first: people label
the memorable cases.
