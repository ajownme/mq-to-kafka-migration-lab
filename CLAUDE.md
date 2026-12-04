# CLAUDE.md: project guide

## What this is
`mq-to-kafka-triage-lab`: synthetic legacy+modern event stack, a read-only AI triage agent, and an
eval harness. It is a public portfolio project. Read `README.md` (status table) and
`docs/BACKLOG.md` (what to do next) first.

## Hard rules (do not break these)
1. **Synthetic only.** Never add real company names, code, schemas, topic names, hostnames or
   numbers. The bridge is called `mq-kafka-bridge`. Keep names generic.
2. **The agent is read-only by construction.** Agents receive a `Snapshot` and return a
   `Diagnosis`. Never give an agent a DB/queue/container handle or any write capability. Autonomy
   work lives only in the sandboxed executor described in `docs/AUTONOMY.md`.
3. **Do not tune the data or the scorer to make numbers go up.** The synthetic generators and the
   `rules` agent have the same author, so a high score is not evidence. If a scenario fails,
   report it; only change the agent honestly or fix a real harness bug.
4. **Ground truth must be machine-checkable** (signals, tags, taxonomy values). Free text goes in `notes`.
5. **Label verified vs unverified.** Anything not actually run (Docker stack, live LLM) must say so
   in docs and code comments until it has been run.
6. **No unverified claims about results.** Any metric in docs must come from a command in the repo.

## Commands
```
make install | install-all | test | lint | eval | eval-naive | eval-llm
triage-lab gen-snapshots | eval --agent rules|rules-v2|naive|llm [--only S03] [--fail-under 0.9] [--label live]
triage-lab report | robustness --agent rules | autonomy-demo | record
make infra-up | register-cdc | apps-up | down | fault-smoke   # live stack (verified)
python -m triage_lab.injector burst|slow-consumer|ramp|stale-lock|outage|schema-drift|stall|clear
python scripts/record_live.py [S01 S05-A ...]                  # live snapshots, ~3.5 h for all
```
Python 3.11+. Tests: `pytest -q` (must stay green). CI: `.github/workflows/ci.yml` (green on GitHub).

## Conventions
- Scenarios: edit `scenarios/incident-scenarios.yaml`, then add a generator in
  `telemetry/synth.py` (deterministic, seeded, noisy baselines, a look-alike confounder where
  one exists). Use `/new-scenario`.
- Every event carries `event_id` + `origin` (see `services/common.py: envelope`). Keep it.
- New signal or fact: add it to the taxonomy first (`test_scenarios.py` enforces this).
- Prefer small, tested changes. Update `docs/SCENARIOS.md` status and `docs/BACKLOG.md` as you go.

## Current focus
See `docs/BACKLOG.md`. Done: B1, B4 (except S07/S09), B5 (live snapshots scored, rules-v2), B6, B7,
B8 (dry run, chunked replay), B10. Open: B11 (employer/IP checklist items, owner to confirm), repeat live runs, B3 (reverse bridge lane + S07/S09),
B9 recording, B12 watch mode, B2 (LLM agent; no API key available, optional).
Any answer-key change goes in the change log in `docs/RESULTS.md` section 6, with the numbers
from before. Keep `rules` (v1) unchanged as the baseline.
