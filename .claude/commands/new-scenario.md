---
description: Add a new incident scenario end to end (YAML, synthetic snapshot, live fault, tests)
argument-hint: <short description of the incident>
---
Add a new incident scenario: $ARGUMENTS

1. Read docs/SCENARIOS.md, docs/DATA-CONTRACT.md and scenarios/incident-scenarios.yaml.
2. Pick the next free id. Add the scenario to the YAML with ground truth: root cause, location,
   required_signals, must_rule_out, expected_action_class, acceptable/forbidden action tags.
   Use only tags and signals from the taxonomy; extend the taxonomy first if needed.
3. Add a synthetic generator in src/migration_lab/telemetry/synth.py (deterministic, with noise).
   Make it look like production: noisy baselines, a look-alike confounder where one exists.
4. Add the live fault in src/migration_lab/injector/faults.py and a plan in scripts/record_live.py.
   If the stack is up, record it and compare with `python scripts/compare_live.py`; when live and
   synthetic disagree, fix the generator from the measured data and say so.
5. Run `make test`, update docs/SCENARIOS.md, and note the change for the next dataset release.
