---
description: Add a new incident scenario end to end (YAML, synthetic snapshot, tests)
argument-hint: <short description of the incident>
---
Add a new incident scenario: $ARGUMENTS

1. Read docs/SCENARIOS.md, docs/EVAL-DESIGN.md and scenarios/incident-scenarios.yaml.
2. Pick the next free id. Add the scenario to the YAML with ground truth: root cause, location,
   required_signals, must_rule_out, expected_action_class, acceptable/forbidden action tags.
   Use only tags and signals from the taxonomy; extend the taxonomy first if needed.
3. Add a synthetic generator in src/triage_lab/telemetry/synth.py (deterministic, with noise).
   Make it look like production: noisy baselines, a look-alike confounder where one exists.
4. Make sure the `rules` agent is NOT hand-tuned to the new scenario. Let it fail if it fails;
   then decide whether to improve the rules agent honestly.
5. Run `make test` and `make eval`, and update the status table in docs/SCENARIOS.md.
