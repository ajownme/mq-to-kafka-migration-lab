# mq-to-kafka-triage-lab

**Can an AI agent triage incidents in a half-migrated system, and how would you know?**

When a legacy system is replaced piece by piece (the *strangler fig* pattern), old and new run side
by side: a message queue on one side, Kafka on the other, a bridge and change-data-capture in
between. The hardest incidents live in those joints. A lag spike might be a write burst, a slow
consumer, a saturated bridge, a stalled pipeline, or nothing at all.

This lab builds that system for real, breaks it on purpose, and **scores** a triage agent on its
diagnoses: right cause, right evidence, safe action, honest confidence, and how early it saw the
problem coming.

- **A live stack** (Docker): ActiveMQ + Postgres (legacy), Kafka + Postgres (modern), an MQ-Kafka
  event bridge, Debezium CDC, a batch job and a read-only monitor.
- **A fault injector** for the incidents such systems really have: write bursts, slow consumers,
  CPU-capped bridge saturation, stale DB locks, downstream outages with dead letters, schema drift,
  stalled consumers.
- **11 scenarios with machine-checkable ground truth**, including look-alikes and benign negative
  controls that punish an agent for crying wolf.
- **A read-only triage agent** (tier 2: diagnoses and recommends, cannot act) and an **eval harness**
  that grades it.
- **A sandboxed autonomy demo** (tier 3): one action, dead-letter replay, behind deterministic guards,
  an audit log, a kill switch and graduated promotion/demotion.

Everything is **synthetic**: no real company code, data or architecture.

## Results at a glance

From `triage-lab eval` + `triage-lab report`, on synthetic snapshots and on 10 scenarios recorded
from the live Docker stack (details and commands in [docs/RESULTS.md](docs/RESULTS.md)):

| Agent | Written-for scenarios, synthetic / live | Held-out, synthetic / live | False alarms on benign controls (live) |
|---|---|---|---|
| `naive` (thresholds + canned runbooks) | 0.305 / 0.296 | 0.112 / 0.105 | 0 of 2, but 7 forbidden actions |
| `rules` v1 (written from synthetic data) | 0.950 / 0.815 | 0.367 / 0.363 | 2 of 2 |
| `rules-v2` (two rules rewritten from live data) | **1.000 / 0.995** | 0.479 / 0.382 | 2 of 2 |
| `llm` | not measured (needs an API key, backlog B2) | | |

Three things stand out:
- **Rules score high on the incidents their author had in mind and poorly on the ones they
  didn't:** a renamed error class, a consumer that stopped instead of slowing down, a planned batch
  that looks like a burst.
- **The live stack broke the synthetic data's assumptions.** A write burst backed up in the
  consumer, not in CDC. A bridge pinned at 99% CPU throttle was still keeping up. A rules agent
  written from the synthetic data inherited both errors.
- **Rewriting the rules from live data fixed those and created a new false alarm.** That is the
  bar an LLM agent has to clear.

The answer key was corrected once after the live run, in the open:
[change log](docs/RESULTS.md#6-answer-key-change-log). The harness also caught itself being gamed: a constant guesser once
scored 1.0 on early-warning lead time ([docs/LESSONS.md](docs/LESSONS.md)).

## Start here

| If you want to... | Read |
|---|---|
| understand what was learned | [docs/LESSONS.md](docs/LESSONS.md) |
| see every number and the command that produced it | [docs/RESULTS.md](docs/RESULTS.md) |
| follow one incident end to end | [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md) |
| see the incidents | [docs/SCENARIOS.md](docs/SCENARIOS.md) |
| see how scoring works and why | [docs/EVAL-DESIGN.md](docs/EVAL-DESIGN.md) |
| see the system | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| see how far autonomy goes, and where it stops | [docs/AUTONOMY.md](docs/AUTONOMY.md) |
| run it | [docs/SETUP.md](docs/SETUP.md) |

## Quickstart (replay mode: no Docker, no API key, ~1 minute)

```bash
python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest -q
triage-lab gen-snapshots              # synthetic snapshots for all 11 scenarios
triage-lab eval --agent rules         # per-scenario scores
triage-lab eval --agent naive         # watch the hard fails
triage-lab report                     # accuracy, false-positive rate, confusions -> results/REPORT.md
triage-lab robustness --agent rules   # scores under noisy / missing telemetry
triage-lab autonomy-demo              # graduated autonomy for dead-letter replay (dry run)
```

`make` targets wrap these. On Windows without `make`, see [docs/SETUP.md](docs/SETUP.md).

## Status

| Part | State |
|---|---|
| Snapshot schema, generators, scoring, eval runner, report, robustness, CLI | **Built, tested** (59 tests) |
| `naive` and `rules` agents | **Built, tested** |
| 11 scenarios (S01-S06, S08, S10 with variants) | **Built**, synthetic snapshots |
| Live stack, monitor, fault injector | **Runs** on Docker Desktop / WSL 2; every fault exercised. S03 calibrated (bridge at 0.15 CPU) |
| Live snapshots scored (B5) | **Done** for 10 scenarios (one run each): rules 0.865 in-sample / 0.363 held-out live, see [RESULTS.md](docs/RESULTS.md#5-live-stack-verified-2026-12-03) |
| Graduated-autonomy executor | **Built, tested, dry run only** (replay not wired to Kafka) |
| LLM agent | **Written, tested with a fake client only.** Real run needs `ANTHROPIC_API_KEY` (B2) |
| Modern -> legacy bridge lane, S07, S09 | **Planned** ([docs/BACKLOG.md](docs/BACKLOG.md)) |

## Layout

```
scenarios/incident-scenarios.yaml   source of truth: taxonomy, scoring, scenarios + ground truth
src/triage_lab/telemetry/           snapshot schema, synthetic generators, recorder, perturbation
src/triage_lab/agents/              naive, rules, llm (read-only: never import executor/)
src/triage_lab/evals/               scoring, scenario loader, runner, report
src/triage_lab/executor/            tier-3 sandbox: guards, promotion, executor, demo
src/triage_lab/services/            live-stack services (bridge, modern service, legacy app, ...)
src/triage_lab/injector/            live fault injector
scripts/                            fault smoke test, live recording
docs/                               see "Start here"
```

## License

MIT, see [LICENSE](LICENSE).
